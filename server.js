const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const server=http.createServer((req,res)=>{
  res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
  fs.createReadStream(path.join(__dirname,'index.html')).pipe(res);
});
const wss=new WebSocketServer({server,maxPayload:8*1024*1024});
const rooms={};
const code=()=>Math.random().toString(36).slice(2,6).toUpperCase();
const send=(ws,o)=>ws.readyState===1&&ws.send(JSON.stringify(o));
const bcast=(rm,o,except)=>rm.clients.forEach(c=>c!==except&&send(c,o));
const players=rm=>({t:'players',ids:[...rm.clients].map(c=>c.id)});

function scatter(W,H,w,h){
  const TW=W*1.8,TH=H*1.8,fx=W*.4,fy=H*.4;let x,y,n=0;
  do{x=Math.random()*(TW-w);y=Math.random()*(TH-h);n++}
  while(n<60&&x+w>fx&&x<fx+W&&y+h>fy&&y<fy+H);
  return {x,y};
}
function release(rm,id){
  rm.pieces.forEach((p,i)=>{if(p.h===id){p.h=null;bcast(rm,{t:'drop',id:i,x:p.x,y:p.y,l:0})}});
}
function join(ws,rm){
  // aynı oyuncunun eski (kopmuş) bağlantısını temizle
  for(const c of [...rm.clients]){
    if(c!==ws&&c.id===ws.id){rm.clients.delete(c);c.room=null;release(rm,c.id);c.terminate()}
  }
  ws.room=rm;rm.clients.add(ws);clearTimeout(rm.timer);
  send(ws,{t:'state',you:ws.id,room:rm.id,img:rm.img,W:rm.W,H:rm.H,cols:rm.cols,rows:rm.rows,seed:rm.seed,pieces:rm.pieces});
  bcast(rm,players(rm));
}

wss.on('connection',ws=>{
  ws.id=Math.random().toString(36).slice(2,8);
  ws.alive=true;
  ws.on('pong',()=>ws.alive=true);
  ws.on('message',raw=>{
    ws.alive=true;
    let m;try{m=JSON.parse(raw)}catch{return}
    if(m.t==='ping')return send(ws,{t:'pong'});
    if((m.t==='create'||m.t==='join')&&/^\w{4,16}$/.test(String(m.pid)))ws.id=String(m.pid);
    if(m.t==='create'){
      const cols=m.cols|0,rows=m.rows|0,W=+m.W,H=+m.H;
      if(!(cols>=2&&cols<=30&&rows>=2&&rows<=30&&W>0&&H>0&&typeof m.img==='string'&&m.img.startsWith('data:image/')))
        return send(ws,{t:'err',msg:'Geçersiz istek'});
      let id;do id=code();while(rooms[id]);
      const w=W/cols,h=H/rows;
      const pieces=Array.from({length:cols*rows},()=>({...scatter(W,H,w,h),l:0,h:null}));
      rooms[id]={id,img:m.img,W,H,cols,rows,seed:Math.floor(Math.random()*1e9),pieces,clients:new Set()};
      return join(ws,rooms[id]);
    }
    if(m.t==='join'){
      const rm=rooms[String(m.room).toUpperCase()];
      if(!rm)return send(ws,{t:'err',msg:'Oda bulunamadı (sunucu yeniden başlamış olabilir). Yeni oda oluşturun.'});
      return join(ws,rm);
    }
    const rm=ws.room;if(!rm)return;
    const id=m.id|0,p=rm.pieces[id];if(!p)return;
    if(m.t==='grab'){
      if(p.l||(p.h&&p.h!==ws.id))return send(ws,{t:'drop',id,x:p.x,y:p.y,l:p.l});
      p.h=ws.id;bcast(rm,{t:'grab',id,by:ws.id},ws);
    }else if(p.h===ws.id&&isFinite(m.x)&&isFinite(m.y)){
      p.x=+m.x;p.y=+m.y;
      if(m.t==='move')bcast(rm,{t:'move',id,x:p.x,y:p.y},ws);
      else if(m.t==='drop'){
        p.h=null;
        const w=rm.W/rm.cols,h=rm.H/rm.rows;
        const tx=rm.W*.4+(id%rm.cols)*w,ty=rm.H*.4+Math.floor(id/rm.cols)*h;
        if(Math.hypot(p.x-tx,p.y-ty)<Math.min(w,h)*.5){p.x=tx;p.y=ty;p.l=1}
        bcast(rm,{t:'drop',id,x:p.x,y:p.y,l:p.l});
        if(rm.pieces.every(q=>q.l))bcast(rm,{t:'done'});
      }
    }
  });
  ws.on('close',()=>{
    const rm=ws.room;if(!rm)return;
    rm.clients.delete(ws);
    release(rm,ws.id);
    bcast(rm,players(rm));
    if(!rm.clients.size)rm.timer=setTimeout(()=>delete rooms[rm.id],3600e3);
  });
});
// bağlantıyı canlı tut, ölü bağlantıları temizle
setInterval(()=>wss.clients.forEach(c=>{
  if(!c.alive)return c.terminate();
  c.alive=false;c.ping();
}),25000);
server.listen(process.env.PORT||3000,()=>console.log('http://localhost:3000'));
