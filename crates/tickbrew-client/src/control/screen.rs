//! `client:/screen`: the picture of the window and its accessibility tree, as the user sees them.
//!
//! A request is taken in the UI thread and waits for a frame. The picture is asked of the painting from the drawing
//! of one frame, so a window that is not drawn is never painted for an agent; the tree is read from the output of a
//! pass. What arrived is checked against the connect form as that frame drew it, a picture is encoded outside the UI
//! thread, and the rights are checked again right before the answer is queued. Nothing is captured, built or kept
//! while nobody asks.
//!
//! The answer of `frame` is `{"width","height","pixels_per_point","taken_ns","png"}`, `png` in base64. The answer of
//! `tree` is `{"taken_ns","focus","root","nodes"}`: `focus` and `root` are ids, which are decimal strings, and each
//! node, parents before children, is `{"id","role","name","value","state","bounds","children"}`:
//! - `role`: the role of AccessKit in snake case, as `button`, `text_input`, `window`;
//! - `name`: its label, or the text of the nodes that label it; `null` without one. The text of a plain `label` is its
//!   `value`;
//! - `value`: a text, a number or `null`;
//! - `state`: `{"disabled": bool, "selected": bool|null, "toggled": "true"|"false"|"mixed"|null,
//!   "expanded": bool|null}`, `null` where it does not apply;
//! - `bounds`: `{"x","y","width","height"}` in points from the top left of the window, or `null`;
//! - `children`: ids.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
    time::Instant,
};

use egui::{
    ColorImage, Context, FullOutput, Plugin, ScreenshotCallback, Ui, ViewportCommand,
    accesskit::{self, Affine, Node, NodeId, Toggled, TreeUpdate},
};
use serde_json::{Value, json};
use tickbrew_client_core::control::{
    ControlOperation, RecordEntry, RecordOperation, RecordPath, RecordResult, check_operation,
    required_rights,
};

use super::{
    channel::{Channel, Host, grant},
    conn::{Conn, Refusal, locked},
    ops::Request,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Picture {
    Tree,
    Frame,
}

impl Picture {
    fn operation(self) -> ControlOperation {
        match self {
            Self::Tree => ControlOperation::ReadScreenTree,
            Self::Frame => ControlOperation::ReadScreenFrame,
        }
    }
}

const HIDDEN: Refusal = Refusal::new(RecordResult::Unavailable, "the window is hidden");
const NO_FRAME: Refusal = Refusal::new(RecordResult::Unavailable, "no frame came in time");

struct Waiter {
    conn: Arc<Conn>,
    request: Request,
    picture: Picture,
    deadline: Instant,
}

/// What the last frame that was drawn showed.
#[derive(Debug, Clone, Copy, Default)]
struct Drawn {
    connect_form: bool,
    pixels_per_point: f32,
}

struct Shot {
    image: Arc<ColorImage>,
    taken_ns: u64,
    drawn: Drawn,
}

/// The answer of what arrived, and who waits for it. `body` is empty while it is encoded.
struct Ready {
    waiters: Vec<Waiter>,
    body: Arc<OnceLock<Option<String>>>,
}

#[derive(Default)]
pub(super) struct Screen {
    /// Requests whose frame has not come yet.
    waiting: Vec<Waiter>,
    ready: Vec<Ready>,
    /// The one picture that was asked of the painting; it puts it here.
    capture: Option<Arc<Mutex<Option<Shot>>>>,
    drawn: Arc<Mutex<Drawn>>,
    /// Of the window, once a tree was asked for.
    tree_of: Option<Context>,
}

impl Screen {
    /// Every request that waits, for the end of the channel.
    pub(super) fn take_all(&mut self) -> Vec<(Arc<Conn>, Request)> {
        self.capture = None;
        self.waiting
            .drain(..)
            .chain(self.ready.drain(..).flat_map(|ready| ready.waiters))
            .map(|waiter| (waiter.conn, waiter.request))
            .collect()
    }

    fn waits_for(&self, picture: Picture) -> bool {
        self.waiting.iter().any(|waiter| waiter.picture == picture)
    }
}

impl Channel {
    /// Takes a request whose rights were checked.
    pub(super) fn take_screen(
        &mut self,
        conn: Arc<Conn>,
        request: Request,
        picture: Picture,
        host: &dyn Host,
    ) {
        let refusal = if host.state().show_connect_form {
            Some(Refusal::FORBIDDEN)
        } else if host.window_reported_hidden() {
            Some(HIDDEN)
        } else if !conn.claim_screen(request.id) {
            Some(Refusal::new(
                RecordResult::RateLimited,
                "a picture of the window already waits on this connection",
            ))
        } else {
            None
        };
        let waiter = Waiter {
            conn,
            request,
            picture,
            deadline: Instant::now() + self.shared.limits.frame,
        };
        if let Some(refusal) = refusal {
            self.turn_down_screen(&waiter, refusal);
            return;
        }
        if picture == Picture::Tree
            && let Some(ctx) = host.context()
        {
            let probe = ctx.plugin_or_default::<TreeProbe>();
            let mut probe = probe.lock();
            probe.wanted = true;
            probe.drawn = Arc::clone(&self.screen.drawn);
            self.screen.tree_of = Some(ctx.clone());
        }
        self.screen.waiting.push(waiter);
        self.wake_after(self.shared.limits.frame);
        (self.shared.wake)();
    }

    /// Takes what arrived of the frames, gives up what no frame will bring, and answers what is ready.
    pub(super) fn follow_screen(&mut self, host: &dyn Host) {
        if self.screen.waiting.is_empty() && self.screen.ready.is_empty() {
            self.withdraw_captures();
            return;
        }
        self.refresh();
        for waiter in std::mem::take(&mut self.screen.waiting) {
            match waiter.conn.closed() {
                Some(result) => {
                    self.turn_down_screen(
                        &waiter,
                        Refusal::new(result, "the connection is closed"),
                    );
                }
                None => self.screen.waiting.push(waiter),
            }
        }
        // A frame that came is taken before the window is found hidden: it was painted while it was not.
        self.take_frame(host);
        self.take_tree(host);
        let hidden = host.window_reported_hidden() || host.window_undrawn();
        let now = Instant::now();
        for waiter in std::mem::take(&mut self.screen.waiting) {
            if hidden {
                self.turn_down_screen(&waiter, HIDDEN);
            } else if now >= waiter.deadline {
                self.turn_down_screen(&waiter, NO_FRAME);
            } else {
                self.screen.waiting.push(waiter);
            }
        }
        self.withdraw_captures();
        self.answer_screen(host);
    }

    /// Drops what nobody waits for any more: a late picture finds no place, and no tree is built.
    fn withdraw_captures(&mut self) {
        if !self.screen.waits_for(Picture::Frame) {
            self.screen.capture = None;
        }
        if !self.screen.waits_for(Picture::Tree)
            && let Some(ctx) = &self.screen.tree_of
        {
            ctx.with_plugin(|probe: &mut TreeProbe| {
                probe.wanted = false;
                probe.taken = None;
            });
        }
    }

    /// Those of `picture` that may have what the frame drew; the others are refused.
    fn waiters_for(&mut self, picture: Picture, form: bool, host: &dyn Host) -> Vec<Waiter> {
        let (mine, others) = std::mem::take(&mut self.screen.waiting)
            .into_iter()
            .partition::<Vec<_>, _>(|waiter| waiter.picture == picture);
        self.screen.waiting = others;
        mine.into_iter()
            .filter_map(|waiter| match self.screen_refusal(&waiter, form, host) {
                Some(refusal) => {
                    self.turn_down_screen(&waiter, refusal);
                    None
                }
                None => Some(waiter),
            })
            .collect()
    }

    fn take_frame(&mut self, host: &dyn Host) {
        let Some(shot) = self
            .screen
            .capture
            .as_ref()
            .and_then(|slot| locked(slot).take())
        else {
            return;
        };
        self.screen.capture = None;
        let waiters = self.waiters_for(Picture::Frame, shot.drawn.connect_form, host);
        if waiters.is_empty() {
            return;
        }
        let body = Arc::new(OnceLock::new());
        let encoded = Arc::clone(&body);
        let wake = Arc::clone(&self.shared.wake);
        self.off_the_window(move || {
            let _ = encoded.set(frame_body(&shot));
            wake();
        });
        self.screen.ready.push(Ready { waiters, body });
    }

    fn take_tree(&mut self, host: &dyn Host) {
        let Some(taken) = self.screen.tree_of.as_ref().and_then(|ctx| {
            ctx.with_plugin(|probe: &mut TreeProbe| probe.taken.take())
                .flatten()
        }) else {
            return;
        };
        let waiters = self.waiters_for(Picture::Tree, taken.connect_form, host);
        if !waiters.is_empty() {
            self.screen.ready.push(Ready {
                waiters,
                body: Arc::new(OnceLock::from(Some(taken.body))),
            });
        }
    }

    /// Why `waiter` may not have, now, a frame that drew the connect form or not.
    fn screen_refusal(&self, waiter: &Waiter, form: bool, host: &dyn Host) -> Option<Refusal> {
        if let Some(result) = waiter.conn.closed() {
            return Some(Refusal::new(result, "the connection is closed"));
        }
        let allowed = grant(&self.settings, &waiter.conn)
            .is_some_and(|grant| check_operation(grant, waiter.picture.operation()).is_ok());
        (!allowed || form || host.state().show_connect_form).then_some(Refusal::FORBIDDEN)
    }

    fn answer_screen(&mut self, host: &dyn Host) {
        for ready in std::mem::take(&mut self.screen.ready) {
            let Some(body) = ready.body.get() else {
                self.screen.ready.push(ready);
                continue;
            };
            for waiter in ready.waiters {
                let refusal = match body {
                    Some(_) => self.screen_refusal(&waiter, false, host),
                    None => Some(Refusal::new(
                        RecordResult::Unavailable,
                        "the picture could not be encoded",
                    )),
                };
                if let Some(refusal) = refusal {
                    self.turn_down_screen(&waiter, refusal);
                } else if let Some(body) = body {
                    waiter.conn.answer_screen(waiter.request.id, body);
                    self.shared.recorder.line(RecordEntry::outcome(
                        RecordEntry::now_ns(),
                        std::process::id(),
                        waiter.conn.agent.clone(),
                        RecordPath::parse(&waiter.request.path),
                        RecordOperation::Read,
                        required_rights(waiter.picture.operation()),
                        RecordResult::Ok,
                    ));
                }
            }
        }
    }

    fn turn_down_screen(&self, waiter: &Waiter, refusal: Refusal) {
        self.shared.turn_down_with(
            &waiter.conn,
            &waiter.request,
            RecordOperation::Read,
            required_rights(waiter.picture.operation()),
            refusal,
        );
    }

    /// Told at the end of the drawing of each frame: whether it drew the connect form. A picture that is waited for is
    /// asked of the painting here, one at a time; `eframe` gives that of the next frame it paints, after it drew it.
    pub(crate) fn drawn(&mut self, ctx: &Context, connect_form: bool) {
        *locked(&self.screen.drawn) = Drawn {
            connect_form,
            pixels_per_point: ctx.pixels_per_point(),
        };
        if self.screen.capture.is_some()
            || !self.screen.waits_for(Picture::Frame)
            || ctx.will_discard()
        {
            return;
        }
        let slot = Arc::new(Mutex::new(None));
        let taken = Arc::clone(&slot);
        let drawn = Arc::clone(&self.screen.drawn);
        let wake = Arc::clone(&self.shared.wake);
        ctx.send_viewport_cmd(ViewportCommand::Screenshot(ScreenshotCallback::new(
            move |image| {
                let drawn = *locked(&drawn);
                *locked(&taken) = Some(Shot {
                    image,
                    taken_ns: RecordEntry::now_ns(),
                    drawn,
                });
                wake();
            },
        )));
        self.screen.capture = Some(slot);
    }
}

/// The answer of `frame`, or `None` if the image cannot be encoded.
fn frame_body(shot: &Shot) -> Option<String> {
    let [width, height] = shot.image.size;
    let pixels: Vec<u8> = shot
        .image
        .pixels
        .iter()
        .flat_map(|pixel| pixel.to_srgba_unmultiplied())
        .collect();
    let mut bytes = Vec::new();
    let mut encoder = png::Encoder::new(
        &mut bytes,
        u32::try_from(width).ok()?,
        u32::try_from(height).ok()?,
    );
    encoder.set_color(png::ColorType::Rgba);
    encoder.set_depth(png::BitDepth::Eight);
    encoder.set_compression(png::Compression::Fast);
    let mut writer = encoder.write_header().ok()?;
    writer.write_image_data(&pixels).ok()?;
    writer.finish().ok()?;
    Some(
        json!({
            "width": width,
            "height": height,
            "pixels_per_point": shot.drawn.pixels_per_point,
            "taken_ns": shot.taken_ns,
            "png": base64(&bytes),
        })
        .to_string(),
    )
}

/// Base64 (RFC 4648), with padding.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let at = |i: usize| u32::from(chunk.get(i).copied().unwrap_or(0));
        let group = at(0) << 16 | at(1) << 8 | at(2);
        for i in 0..4 {
            text.push(if i <= chunk.len() {
                char::from(ALPHABET[(group >> (18 - 6 * i) & 63) as usize])
            } else {
                '='
            });
        }
    }
    text
}

struct Taken {
    body: String,
    connect_form: bool,
}

/// Reads the accessibility tree from the output of a pass, when one is wanted. Where the tree is not made, it is
/// turned on for one pass, made at once in the same frame, and turned off again; where a screen reader has it on, it
/// is left alone.
#[derive(Default)]
struct TreeProbe {
    wanted: bool,
    /// The tree is on because of this probe.
    ours: bool,
    drawn: Arc<Mutex<Drawn>>,
    taken: Option<Taken>,
}

impl Plugin for TreeProbe {
    fn debug_name(&self) -> &'static str {
        "tickbrew control tree"
    }

    fn on_begin_pass(&mut self, ui: &mut Ui) {
        let ctx = ui.ctx();
        // There is a root node only where the tree is being made.
        if self.wanted
            && ctx
                .accesskit_node_builder(egui::accesskit_root_id(), |_| ())
                .is_none()
        {
            // Turned on only where another pass of this frame can still make the tree, before the system is heard
            // again: a screen reader that starts is then never turned off. Otherwise in the next frame.
            if ctx.current_pass_index() == 0 {
                ctx.enable_accesskit();
                self.ours = true;
                ctx.request_discard("control: accessibility tree");
            }
            ctx.request_repaint();
        }
    }

    fn output_hook(&mut self, ctx: &Context, output: &mut FullOutput) {
        // The tree of a pass that is discarded is of a window that was never shown.
        let discarded = output.platform_output.requested_discard()
            && output.platform_output.num_completed_passes
                < ctx.options(|options| options.max_passes.get());
        if self.wanted
            && !discarded
            && let Some(update) = &output.platform_output.accesskit_update
        {
            self.wanted = false;
            self.taken = Some(Taken {
                body: tree_body(update, RecordEntry::now_ns()),
                connect_form: locked(&self.drawn).connect_form,
            });
            ctx.request_repaint();
        }
        if self.ours && !self.wanted {
            ctx.disable_accesskit();
            self.ours = false;
        }
    }
}

fn snake_case(role: accesskit::Role) -> String {
    let mut name = String::new();
    for c in format!("{role:?}").chars() {
        if c.is_ascii_uppercase() && !name.is_empty() {
            name.push('_');
        }
        name.push(c.to_ascii_lowercase());
    }
    name
}

/// The text that names a node: its own label, or that of the nodes that label it.
fn name_of(node: &Node, nodes: &HashMap<NodeId, &Node>) -> Option<String> {
    if let Some(label) = node.label() {
        return Some(label.to_owned());
    }
    let labels: Vec<&str> = node
        .labelled_by()
        .iter()
        .filter_map(|id| nodes.get(id))
        .filter_map(|other| other.label().or_else(|| other.value()))
        .collect();
    (!labels.is_empty()).then(|| labels.join(" "))
}

/// The answer of `tree`, in the form the head of this file says.
fn tree_body(update: &TreeUpdate, taken_ns: u64) -> String {
    let nodes: HashMap<NodeId, &Node> = update.nodes.iter().map(|(id, node)| (*id, node)).collect();
    let root = update.tree.as_ref().map(|tree| tree.root);
    let mut listed = Vec::with_capacity(nodes.len());
    // With the transform of its ancestors. That of the root is from points to pixels, and the bounds are in points.
    let mut next: Vec<(NodeId, Affine)> =
        root.into_iter().map(|id| (id, Affine::IDENTITY)).collect();
    while let Some((id, above)) = next.pop() {
        let Some(node) = nodes.get(&id) else {
            continue;
        };
        let transform = match node.transform() {
            Some(own) if Some(id) != root => above * *own,
            _ => above,
        };
        let children: Vec<&NodeId> = node
            .children()
            .iter()
            .filter(|child| nodes.contains_key(child))
            .collect();
        next.extend(children.iter().rev().map(|child| (**child, transform)));
        let value = node
            .value()
            .map(Value::from)
            .or_else(|| node.numeric_value().map(Value::from));
        let bounds = node.bounds().map(|bounds| {
            let at = transform.transform_rect_bbox(bounds);
            json!({"x": at.x0, "y": at.y0, "width": at.x1 - at.x0, "height": at.y1 - at.y0})
        });
        let toggled = node.toggled().map(|toggled| match toggled {
            Toggled::True => "true",
            Toggled::False => "false",
            Toggled::Mixed => "mixed",
        });
        listed.push(json!({
            "id": id.0.to_string(),
            "role": snake_case(node.role()),
            "name": name_of(node, &nodes),
            "value": value,
            "state": {
                "disabled": node.is_disabled(),
                "selected": node.is_selected(),
                "toggled": toggled,
                "expanded": node.is_expanded(),
            },
            "bounds": bounds,
            "children": children.iter().map(|child| child.0.to_string()).collect::<Vec<_>>(),
        }));
    }
    json!({
        "taken_ns": taken_ns,
        "focus": update.focus.0.to_string(),
        "root": root.map(|id| id.0.to_string()),
        "nodes": listed,
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The test vectors of RFC 4648 section 10.
    #[test]
    fn base64_has_the_vectors_of_rfc_4648() {
        for (plain, coded) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(plain.as_bytes()), coded);
        }
    }
}
