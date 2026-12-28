/* 极简 MQTT-over-WebSocket 客户端（CONNECT / SUBSCRIBE / PUBLISH QoS0 / PING） */
function MQLite(url){
  this.url = url; this.ws = null; this.cb = null; this.onopen = null; this.onclose = null;
  this.pid = 1; this.connected = false; this.buf = new Uint8Array(0);
  this._ka = null;
}
MQLite.prototype._enc = function(len){
  var out = [];
  do { var d = len % 128; len = Math.floor(len/128); if(len>0) d |= 128; out.push(d); } while(len>0);
  return new Uint8Array(out);
};
MQLite.prototype._str = function(s){
  var bytes = new TextEncoder().encode(s), out = new Uint8Array(bytes.length+2);
  out[0] = (bytes.length>>8)&255; out[1] = bytes.length&255; out.set(bytes,2); return out;
};
MQLite.prototype._send = function(type, payload){
  if(!this.ws || this.ws.readyState !== 1) return;
  var head = this._enc(payload.length), pkt = new Uint8Array(1+head.length+payload.length);
  pkt[0] = type; pkt.set(head,1); pkt.set(payload,1+head.length);
  try{ this.ws.send(pkt); }catch(e){}
};
MQLite.prototype.connect = function(clientId){
  var self = this;
  try{ this.ws = new WebSocket(this.url, "mqtt"); }catch(e){ this.onclose && this.onclose("ws"); return; }
  this.ws.binaryType = "arraybuffer";
  this.ws.onopen = function(){
    var name = self._str("MQTT");
    var vh = new Uint8Array(name.length + 4);
    vh.set(name, 0);
    vh[name.length] = 4;
    vh[name.length+1] = 2;
    vh[name.length+2] = 0;
    vh[name.length+3] = 60;
    var cid = self._str(clientId);
    var body = new Uint8Array(vh.length + cid.length);
    body.set(vh,0); body.set(cid, vh.length);
    self._send(0x10, body);
  };
  this.ws.onmessage = function(ev){ self._onData(new Uint8Array(ev.data)); };
  this.ws.onclose = function(){ self.connected = false; if(self._ka){ clearInterval(self._ka); self._ka = null; } self.onclose && self.onclose(); };
  this.ws.onerror = function(){ self.onclose && self.onclose(); };
};
MQLite.prototype._onData = function(chunk){
  var merged = new Uint8Array(this.buf.length + chunk.length);
  merged.set(this.buf,0); merged.set(chunk, this.buf.length); this.buf = merged;
  while(this.buf.length >= 2){
    var mul = 1, len = 0, i = 1, b;
    do{
      if(i >= this.buf.length) return;
      b = this.buf[i++]; len += (b & 127) * mul; mul *= 128;
    }while(b & 128);
    var need = i + len;
    if(this.buf.length < need) return;
    var type = this.buf[0] >> 4, body = this.buf.slice(i, need);
    this.buf = this.buf.slice(need);
    if(type === 2){
      this.connected = true;
      var self = this;
      this._ka = setInterval(function(){ self._send(0xC0, new Uint8Array(0)); }, 30000);
      this.onopen && this.onopen();
    }else if(type === 3){
      var tl = (body[0]<<8) | body[1];
      var topic = new TextDecoder().decode(body.slice(2, 2+tl));
      var payload = body.slice(2+tl);
      this.cb && this.cb(topic, payload);
    }
  }
};
MQLite.prototype.subscribe = function(topic){
  var t = this._str(topic), pid = this.pid++ & 65535;
  var body = new Uint8Array(t.length + 3);
  body[0] = (pid>>8)&255; body[1] = pid&255; body.set(t,2); body[t.length+2] = 0;
  this._send(0x82, body);
};
MQLite.prototype.publish = function(topic, payloadStr){
  if(!this.connected) return false;
  var t = this._str(topic), p = new TextEncoder().encode(payloadStr);
  var body = new Uint8Array(t.length + p.length);
  body.set(t,0); body.set(p, t.length);
  this._send(0x30, body);
  return true;
};
MQLite.prototype.close = function(){
  this.connected = false;
  if(this._ka){ clearInterval(this._ka); this._ka = null; }
  try{ this.ws && this.ws.close(); }catch(e){}
  this.ws = null;
};
