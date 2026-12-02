/* اتصال احتياطي عن طريق سيرفر رسائل (MQTT)، يشتغل على أي شبكة: 4G أو 5G أو واي فاي.
   الآيباد يسمع على سيرفرين، والتلفون يتصل بواحد منهم، وإذا فشل يجرب الثاني. */
(function(){
const BR=['wss://broker.hivemq.com:8884/mqtt','wss://broker.emqx.io:8084/mqtt'],NS='etihad55x/';
class Em{constructor(){this.h={}}on(e,f){(this.h[e]=this.h[e]||[]).push(f);return this}emit(e,...a){(this.h[e]||[]).forEach(f=>{try{f(...a)}catch(x){console.error(x)}})}}
const rid=()=>Math.random().toString(36).slice(2,10);
const parse=b=>{try{return JSON.parse(typeof b==='string'?b:new TextDecoder().decode(b))}catch(e){return null}};
const OPT=(id,rp)=>({clientId:id,keepalive:15,reconnectPeriod:rp,connectTimeout:8000,clean:true});
window.MQ_OK=()=>!!(window.mqtt&&window.mqtt.connect);

/* ===== جهة الآيباد ===== */
class HConn extends Em{constructor(h,id){super();this.host=h;this.cid=id;this.open=false;this.last=Date.now()}
 send(d){if(!this.open)throw new Error('closed');this.host.pub(this.cid,{k:'d',d})}
 close(){if(this.closed)return;this.host.pub(this.cid,{k:'gone'});this._close()}
 _close(){if(this.closed)return;this.closed=true;this.open=false;if(this.host.conns[this.cid]===this)delete this.host.conns[this.cid];this.emit('close')}}
class Host extends Em{constructor(room,url){super();this.conns={};this.ok=false;this.T=NS+room;
  const c=this.c=mqtt.connect(url,OPT('e55h_'+rid(),2000));
  c.on('connect',()=>{c.subscribe(this.T+'/h',{qos:0});if(!this.ok){this.ok=true;this.emit('state')}});
  const down=()=>{if(this.ok){this.ok=false;this.emit('state')}};c.on('close',down);c.on('offline',down);c.on('error',()=>{});
  c.on('message',(t,b)=>{const m=parse(b);if(!m||!m.cid)return;const id=String(m.cid);let k=this.conns[id];
    if(m.k==='hi'){if(k)k._close();k=this.conns[id]=new HConn(this,id);this.pub(id,{k:'ok'});this.emit('connection',k);setTimeout(()=>{if(k.closed)return;k.open=true;k.emit('open')},10);return}
    if(!k){if(m.k!=='bye')this.pub(id,{k:'gone'});return}
    k.last=Date.now();
    if(m.k==='d')k.emit('data',m.d);else if(m.k==='p')this.pub(id,{k:'q'});else if(m.k==='bye')k._close()});
  this.iv=setInterval(()=>{const n=Date.now();Object.values(this.conns).forEach(k=>{if(n-k.last>20000)k._close()})},5000)}
 pub(id,m){try{this.c.publish(this.T+'/c/'+id,JSON.stringify(m),{qos:0})}catch(e){}}
 destroy(){clearInterval(this.iv);Object.values(this.conns).forEach(k=>k._close());try{this.c.end(true)}catch(e){}}}
window.MqHosts=class extends Em{constructor(room){super();this.hs=BR.map(u=>{const h=new Host(room,u);h.on('connection',k=>this.emit('connection',k));h.on('state',()=>this.emit('state'));return h})}
 get ok(){return this.hs.some(h=>h.ok)}
 destroy(){this.hs.forEach(h=>h.destroy())}};

/* ===== جهة التلفون: نفس شكل PeerJS عشان باقي الكود ما يتغير ===== */
let BI=0;
class PConn extends Em{constructor(p){super();this.p=p;this.open=false;this.last=Date.now()}
 send(d){if(!this.open)throw new Error('closed');this.p.pub({k:'d',d})}
 close(){if(this.open)this.p.pub({k:'bye'});this._close()}
 _close(){if(this.closed)return;this.closed=true;this.open=false;clearInterval(this.iv);clearTimeout(this.t);this.emit('close')}}
window.MqPeer=class extends Em{constructor(){super();this.cid=rid();this.destroyed=false;this.disconnected=false;this.opened=false;
  const url=BR[BI%BR.length];const c=this.c=mqtt.connect(url,OPT('e55p_'+this.cid,0));
  this.to=setTimeout(()=>{if(!this.opened&&!this.destroyed){BI++;this.emit('error',{type:'network'})}},9000);
  c.on('connect',()=>{if(this.destroyed)return;this.opened=true;clearTimeout(this.to);this.emit('open',this.cid)});
  c.on('close',()=>{if(this.destroyed||!this.opened)return;this.disconnected=true;if(this.conn)this.conn._close();this.emit('disconnected')});
  c.on('error',()=>{});
  c.on('message',(t,b)=>{const m=parse(b),k=this.conn;if(!m||!k||k.closed)return;
    if(m.k==='ok'){if(!k.open){clearTimeout(k.t);k.open=true;k.last=Date.now();k.emit('open')}}
    else if(m.k==='d'){k.last=Date.now();if(k.open)k.emit('data',m.d)}
    else if(m.k==='q')k.last=Date.now();
    else if(m.k==='gone')k._close()})}
 connect(id){this.T=NS+String(id).replace(/^etihad55-/,'');const k=this.conn=new PConn(this);
  this.c.subscribe(this.T+'/c/'+this.cid,{qos:0},()=>this.pub({k:'hi'}));
  k.t=setTimeout(()=>{if(!k.open&&!k.closed){BI++;this.emit('error',{type:'peer-unavailable'})}},7000);
  k.iv=setInterval(()=>{if(!k.open)return;this.pub({k:'p'});if(Date.now()-k.last>15000){BI++;k._close()}},4000);return k}
 pub(m){m.cid=this.cid;try{this.c.publish(this.T+'/h',JSON.stringify(m),{qos:0})}catch(e){}}
 destroy(){if(this.destroyed)return;this.destroyed=true;clearTimeout(this.to);const k=this.conn;if(k){if(this.T)this.pub({k:'bye'});k.open=false;clearInterval(k.iv);clearTimeout(k.t)}setTimeout(()=>{try{this.c.end(true)}catch(e){}},300)}
 reconnect(){}};
})();
