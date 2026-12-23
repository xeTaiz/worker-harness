/**
 * Minimal DERP relay on loopback (test-only), so that real tailcat processes find each other without an
 * external service. Speaks plain HTTP, which needs `TS_DEBUG_USE_DERP_HTTP=1` in tailcat's environment.
 */
import { createSocket, type RemoteInfo } from "node:dgram";
import { once } from "node:events";
import { createServer, type AddressInfo, type Socket } from "node:net";

/** Frame types, see derp/derp.go of Tailscale. A frame is a type byte, a 32-bit length and the body. */
const SERVER_KEY = 0x01;
const CLIENT_INFO = 0x02;
const SEND_PACKET = 0x04;
const RECV_PACKET = 0x05;
const PING = 0x12;
const PONG = 0x13;
const KEY_BYTES = 32;

function frame(type: number, ...parts: Uint8Array[]): Buffer {
  const body = Buffer.concat(parts);
  const header = Buffer.alloc(5);
  header[0] = type;
  header.writeUInt32BE(body.length, 1);
  return Buffer.concat([header, body]);
}

/** Tells a client its own address. Without STUN tailcat waits several seconds before it uses the relay. */
function stunResponse(request: Buffer, peer: RemoteInfo): Buffer {
  const header = Buffer.from(request.subarray(0, 20));
  header.writeUInt16BE(0x0101, 0);
  header.writeUInt16BE(12, 2);
  // XOR-MAPPED-ADDRESS: port and IPv4 address, combined with the magic cookie of the header.
  const attribute = Buffer.from([0x00, 0x20, 0, 8, 0, 1, 0, 0, ...peer.address.split(".").map((part, index) => Number(part) ^ header[4 + index])]);
  attribute.writeUInt16BE(peer.port ^ header.readUInt16BE(4), 6);
  return Buffer.concat([header, attribute]);
}

export interface FakeRelay {
  mapUrl: string;
  stop(): void;
}

export async function startFakeRelay(): Promise<FakeRelay> {
  const sockets = new Set<Socket>();
  const clients = new Map<string, Socket>();
  const stun = createSocket("udp4");
  stun.on("message", (request, peer) => stun.send(stunResponse(request, peer), peer.port, peer.address));
  stun.bind(0, "127.0.0.1");
  await once(stun, "listening");
  const server = createServer((socket) => {
    let buffer = Buffer.alloc(0);
    let upgraded = false;
    let key = Buffer.alloc(0);
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("error", () => {});
    socket.on("data", (chunk: Buffer) => {
      buffer = Buffer.concat([buffer, chunk]);
      if (!upgraded) {
        const end = buffer.indexOf("\r\n\r\n");
        if (end < 0) return;
        const request = buffer.subarray(0, end).toString();
        buffer = buffer.subarray(end + 4);
        if (!/^upgrade: derp$/im.test(request)) {
          const { port } = server.address() as AddressInfo;
          const node = { Name: "900a", RegionID: 900, HostName: "127.0.0.1", IPv4: "127.0.0.1", IPv6: "none", DERPPort: port, STUNPort: stun.address().port };
          const map = JSON.stringify({ Regions: { "900": { RegionID: 900, RegionCode: "wh", RegionName: "wh", Nodes: [node] } } });
          socket.end(`HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: ${map.length}\r\nConnection: close\r\n\r\n${map}`);
          return;
        }
        upgraded = true;
        socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: DERP\r\nConnection: Upgrade\r\n\r\n");
        socket.write(frame(SERVER_KEY, Buffer.from("DERP🔑"), crypto.getRandomValues(new Uint8Array(KEY_BYTES))));
      }
      while (buffer.length >= 5 && buffer.length >= 5 + buffer.readUInt32BE(1)) {
        const type = buffer[0];
        const end = 5 + buffer.readUInt32BE(1);
        const body = buffer.subarray(5, end);
        buffer = buffer.subarray(end);
        if (type === CLIENT_INFO) {
          key = Buffer.from(body.subarray(0, KEY_BYTES));
          clients.set(key.toString("hex"), socket);
        } else if (type === SEND_PACKET) {
          clients.get(body.subarray(0, KEY_BYTES).toString("hex"))?.write(frame(RECV_PACKET, key, body.subarray(KEY_BYTES)));
        } else if (type === PING) socket.write(frame(PONG, body));
      }
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    mapUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}/derpmap.json`,
    stop: () => {
      stun.close();
      server.close();
      for (const socket of sockets) socket.destroy();
    },
  };
}
