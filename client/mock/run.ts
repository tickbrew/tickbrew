import path from 'node:path';
import { MockGateway } from './gateway.ts';

const args = process.argv.slice(2);
const arg = (n: string): string | undefined => { const i = args.indexOf(n); return i >= 0 ? args[i + 1] : undefined; };
const sd = arg('--static-dir');
const g = new MockGateway({ port: Number(arg('--port') ?? 7600), staticDir: sd ? path.resolve(sd) : undefined });
const port = await g.listen();
console.log(`mock gateway on http://127.0.0.1:${port}`);
