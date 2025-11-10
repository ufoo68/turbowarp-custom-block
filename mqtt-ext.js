// mqtt-min.js
// TurboWarp/Scratch 用: 公開ブローカー向け 超ミニMQTT (WebSocket, v3.1.1)
// できること: CONNECT / SUBSCRIBE(QoS0) / PUBLISH(QoS0) / PING / DISCONNECT
// 前提: 認証なし・公開ブローカー（例: ws://broker.hivemq.com:8000/mqtt）

class MiniMQTT {
  constructor(runtime) {
    this.runtime = runtime;
    this.ws = null;
    this.connected = false;
    this.lastMsg = '';
    this.keepTimer = null; // 30s固定
    this._pendingMessages = 0;
  }

  getInfo() {
    return {
      id: 'minimqtt',
      name: 'MQTT mini',
      color1: '#5C9E5C',
      blocks: [
        { opcode: 'connect', blockType: Scratch.BlockType.COMMAND,
          text: 'MQTTに接続 [SCHEME]://[HOST]:[PORT]/[PATH] clientId [CID]',
          arguments: {
            SCHEME: { type: Scratch.ArgumentType.STRING, defaultValue: 'ws' }, // Web版はwss必須
            HOST:   { type: Scratch.ArgumentType.STRING, defaultValue: 'broker.hivemq.com' },
            PORT:   { type: Scratch.ArgumentType.NUMBER, defaultValue: 8000 },
            PATH:   { type: Scratch.ArgumentType.STRING, defaultValue: 'mqtt' },
            CID:    { type: Scratch.ArgumentType.STRING, defaultValue: 'scratch-' + Math.random().toString(16).slice(2) }
          }
        },
        { opcode: 'disconnect', blockType: Scratch.BlockType.COMMAND, text: 'MQTT切断' },
        { opcode: 'isConnected', blockType: Scratch.BlockType.BOOLEAN, text: '接続中？' },
        { opcode: 'subscribe', blockType: Scratch.BlockType.COMMAND, text: '購読 topic [TOPIC]',
          arguments: { TOPIC: { type: Scratch.ArgumentType.STRING, defaultValue: 'scratch/mqtt' } } },
        { opcode: 'publish', blockType: Scratch.BlockType.COMMAND, text: 'publish topic [TOPIC] msg [MSG]',
          arguments: {
            TOPIC: { type: Scratch.ArgumentType.STRING, defaultValue: 'scratch/mqtt' },
            MSG:   { type: Scratch.ArgumentType.STRING, defaultValue: 'hello' }
          } },
        { opcode: 'lastMessage', blockType: Scratch.BlockType.REPORTER, text: '最後に受信したメッセージ' },
        { opcode: 'onMessage',  blockType: Scratch.BlockType.HAT,      text: 'MQTTで受信したら' }
      ]
    };
  }

  // ---- helpers ----
  _encStr(s) {
    const b = new TextEncoder().encode(String(s));
    const out = new Uint8Array(2 + b.length);
    out[0] = (b.length >> 8) & 0xff; out[1] = b.length & 0xff; out.set(b, 2);
    return out;
  }
  _encVarInt(n) {
    const a = []; do { let byte = n % 128; n = (n / 128) | 0; if (n) byte |= 0x80; a.push(byte); } while (n);
    return new Uint8Array(a);
  }
  _cat(...arrs) {
    let len = 0; for (const a of arrs) len += a.length;
    const out = new Uint8Array(len); let o = 0;
    for (const a of arrs) { out.set(a, o); o += a.length; } return out;
  }

  _pktCONNECT(cid) {
    const vh = this._cat(
      this._encStr('MQTT'),                  // Protocol Name
      new Uint8Array([0x04]),               // Level = 4 (3.1.1)
      new Uint8Array([0x02]),               // Flags: CleanSession=1 以外すべて0
      new Uint8Array([0x00, 30])            // KeepAlive = 30s
    );
    const payload = this._encStr(cid || ('scratch-' + Math.random().toString(16).slice(2)));
    const rl = this._encVarInt(vh.length + payload.length);
    return this._cat(new Uint8Array([0x10, ...rl]), vh, payload); // CONNECT
  }
  _pktPING()       { return new Uint8Array([0xC0, 0x00]); }
  _pktDISCONNECT() { return new Uint8Array([0xE0, 0x00]); }
  _pktSUB(topic) {
    // QoS0だけ、PacketIdは固定1（超簡略）
    const pid = new Uint8Array([0x00, 0x01]);
    const body = this._cat(pid, this._encStr(topic), new Uint8Array([0x00]));
    const rl = this._encVarInt(body.length);
    return this._cat(new Uint8Array([0x82, ...rl]), body);
  }
  _pktPUB(topic, msg) {
    const varHdr = this._encStr(topic);
    const pl = new TextEncoder().encode(String(msg));
    const rl = this._encVarInt(varHdr.length + pl.length);
    return this._cat(new Uint8Array([0x30, ...rl]), varHdr, pl); // QoS0, retain=0
  }

  _onBinary(buf) {
    const u8 = new Uint8Array(buf); if (u8.length < 2) return;
    const type = u8[0] >> 4;
    // Remaining Length decode
    let mul=1, rem=0, i=1, b;
    do { b = u8[i++]; rem += (b & 127) * mul; mul *= 128; } while (b & 128);
    const start = i;

    if (type === 2) { // CONNACK
      this.connected = (u8[start+1] === 0);
      this.runtime.startHats('minimqtt_onMessage');
      return;
    }
    if (type === 3) { // PUBLISH QoS0
      const tlen = (u8[start] << 8) | u8[start+1];
      const tEnd = start + 2 + tlen;
      const payload = u8.slice(tEnd, start + rem);
      this.lastMsg = new TextDecoder().decode(payload);
      this._pendingMessages++;
      this.runtime.startHats('minimqtt_onMessage');
      return;
    }
    // PINGRESP等は無視
  }

  // ---- blocks ----
  connect(args) {
    const scheme = (args.SCHEME || 'ws').toLowerCase();
    const host = String(args.HOST || '').trim();
    const port = Number(args.PORT || 80);
    const path = String(args.PATH || 'mqtt').replace(/^\/+/, '');
    const cid  = String(args.CID  || ('scratch-' + Math.random().toString(16).slice(2)));
    if (!host) { alert('HOSTが空'); return; }

    const url = `${scheme}://${host}:${port}/${path}`;
    if (this.ws) try { this.ws.close(); } catch{}
    this.ws = new WebSocket(url, ['mqtt']);
    this.ws.binaryType = 'arraybuffer';

    this.ws.onopen = () => {
      this.ws.send(this._pktCONNECT(cid));
      if (this.keepTimer) clearInterval(this.keepTimer);
      this.keepTimer = setInterval(() => {
        if (this.connected && this.ws?.readyState === 1) this.ws.send(this._pktPING());
      }, 24000); // ≒ 30s * 0.8
    };
    this.ws.onmessage = (ev) => { if (typeof ev.data === 'object') this._onBinary(ev.data); };
    this.ws.onclose   = () => { this.connected = false; clearInterval(this.keepTimer); this.keepTimer = null; this.runtime.startHats('minimqtt_onMessage'); };
    this.ws.onerror   = (e) => console.error('WS error', e);
  }

  disconnect() {
    try { if (this.ws?.readyState === 1) this.ws.send(this._pktDISCONNECT()); } catch {}
    try { this.ws?.close(); } catch {}
    this.ws = null; this.connected = false;
    if (this.keepTimer) { clearInterval(this.keepTimer); this.keepTimer = null; }
    this._pendingMessages = 0;
  }

  isConnected() { return !!this.connected; }

  subscribe(args) {
    if (!this.connected || this.ws?.readyState !== 1) return;
    const t = String(args.TOPIC || '').trim(); if (!t) return;
    this.ws.send(this._pktSUB(t)); // SUBACKは見ない（簡略）
  }

  publish(args) {
    if (!this.connected || this.ws?.readyState !== 1) return;
    const t = String(args.TOPIC || '').trim(); if (!t) return;
    const m = String(args.MSG ?? '');
    this.ws.send(this._pktPUB(t, m));
  }

  lastMessage() { return this.lastMsg || ''; }
  onMessage() {
    if (this._pendingMessages > 0) {
      this._pendingMessages--;
      return true;
    }
    return false;
  }
}

(function (Scratch) {
  if (!Scratch.extensions) Scratch.extensions = {};
  Scratch.extensions.register(new MiniMQTT(Scratch.runtime));
})(Scratch);
