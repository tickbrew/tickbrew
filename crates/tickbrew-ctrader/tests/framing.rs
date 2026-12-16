use prost::Message;
use tickbrew_ctrader::framing::{
    FrameError, MAX_FRAME_SIZE, decode_tcp, decode_ws, encode_tcp, encode_ws, wrap,
};
use tickbrew_ctrader::pb::{
    ProtoHeartbeatEvent, ProtoMessage, ProtoOaApplicationAuthReq, ProtoOaPayloadType,
    ProtoPayloadType,
};

fn heartbeat() -> ProtoMessage {
    wrap(
        ProtoPayloadType::HeartbeatEvent as u32,
        &ProtoHeartbeatEvent::default(),
        None,
    )
}

fn auth() -> ProtoMessage {
    wrap(
        ProtoOaPayloadType::ProtoOaApplicationAuthReq as u32,
        &ProtoOaApplicationAuthReq {
            payload_type: None,
            client_id: "test".into(),
            client_secret: "test".into(),
        },
        Some("m1".into()),
    )
}

#[test]
fn tcp_round_trip_heartbeat_and_auth() {
    for msg in [heartbeat(), auth()] {
        let mut buf = encode_tcp(&msg).unwrap();
        let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
        assert_eq!(len, buf.len() - 4);
        assert_eq!(decode_tcp(&mut buf).unwrap(), Some(msg));
        assert!(buf.is_empty());
    }
}

#[test]
fn tcp_envelope_carries_inner_message() {
    let msg = decode_tcp(&mut encode_tcp(&auth()).unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(msg.client_msg_id.as_deref(), Some("m1"));
    let inner = ProtoOaApplicationAuthReq::decode(msg.payload.unwrap().as_slice()).unwrap();
    assert_eq!(inner.client_id, "test");
}

#[test]
fn tcp_truncated_frame_waits_for_more_bytes() {
    let full = encode_tcp(&auth()).unwrap();
    for cut in 0..full.len() {
        let mut buf = full[..cut].to_vec();
        assert_eq!(decode_tcp(&mut buf).unwrap(), None, "cut at {cut}");
        assert_eq!(buf.len(), cut, "nothing consumed");
    }
    let mut buf = full[..full.len() - 1].to_vec();
    assert_eq!(decode_tcp(&mut buf).unwrap(), None);
    buf.push(*full.last().unwrap());
    assert_eq!(decode_tcp(&mut buf).unwrap(), Some(auth()));
}

#[test]
fn tcp_two_frames_in_one_buffer() {
    let mut buf = encode_tcp(&heartbeat()).unwrap();
    buf.extend(encode_tcp(&auth()).unwrap());
    assert_eq!(decode_tcp(&mut buf).unwrap(), Some(heartbeat()));
    assert_eq!(decode_tcp(&mut buf).unwrap(), Some(auth()));
    assert_eq!(decode_tcp(&mut buf).unwrap(), None);
}

#[test]
fn tcp_oversized_length_is_an_error() {
    let mut buf = ((MAX_FRAME_SIZE as u32) + 1).to_be_bytes().to_vec();
    assert!(matches!(
        decode_tcp(&mut buf),
        Err(FrameError::FrameTooLarge { .. })
    ));
}

#[test]
fn tcp_garbage_body_is_a_decode_error() {
    let mut buf = 3u32.to_be_bytes().to_vec();
    buf.extend([0xff, 0xff, 0xff]);
    assert!(matches!(decode_tcp(&mut buf), Err(FrameError::Decode(_))));
}

#[test]
fn ws_round_trip_has_no_prefix() {
    for msg in [heartbeat(), auth()] {
        let bytes = encode_ws(&msg);
        assert_eq!(bytes, msg.encode_to_vec());
        assert_eq!(decode_ws(&bytes).unwrap(), msg);
    }
}

#[test]
fn zero_length_tcp_frame_is_rejected() {
    let mut buf = vec![0, 0, 0, 0];
    assert!(matches!(decode_tcp(&mut buf), Err(FrameError::EmptyFrame)));
}

#[test]
fn empty_ws_message_is_rejected() {
    assert!(matches!(decode_ws(&[]), Err(FrameError::EmptyFrame)));
}

#[test]
fn payload_type_zero_is_rejected_in_both_framings() {
    let msg = ProtoMessage {
        payload_type: 0,
        payload: None,
        client_msg_id: None,
    };
    let mut buf = encode_tcp(&msg).unwrap();
    assert!(matches!(
        decode_tcp(&mut buf),
        Err(FrameError::ZeroPayloadType)
    ));
    assert!(matches!(
        decode_ws(&encode_ws(&msg)),
        Err(FrameError::ZeroPayloadType)
    ));
}
