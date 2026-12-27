// Cycle a small, fixed set of PNGs so the tab icon also moves in browsers
// that only show the first frame of animated SVG or GIF favicons.
(() => {
  "use strict";
  // Leave the permanent site icon in the document. Only animate a separate tab icon.
  const source = document.currentScript?.dataset.logo || document.getElementById("appFavicon")?.dataset.logo;
  if (!source) return;
  const studio = source === "studio";
  const link = document.createElement("link");
  link.rel = "icon";
  link.type = "image/png";
  link.sizes = "32x32";
  const quiet = matchMedia("(prefers-reduced-motion: reduce)");
  const canvas = document.createElement("canvas");
  canvas.width = canvas.height = 32;
  const c = canvas.getContext("2d");
  if (!c) return;

  const bg = c.createLinearGradient(6,0,24,32);
  bg.addColorStop(0,studio ? "#3d286a" : "#affef0");
  bg.addColorStop(1,studio ? "#1d1239" : "#30d6be");
  const count = 16;
  const frames = [];
  const custom = [];
  let frame = 0, timer;
  function tile() {
    c.clearRect(0,0,32,32);
    c.beginPath();
    if (c.roundRect) c.roundRect(0,0,32,32,9);
    else c.arc(16,16,16,0,Math.PI*2);
  }
  function draw(i) {
    tile();
    c.fillStyle=bg;
    c.fill();
    c.lineCap=c.lineJoin="round";
    const phase=2*Math.PI*i/count;
    if (studio) {
      c.strokeStyle="#d5bcff";
      c.lineWidth=3.4;
      c.beginPath();
      for (let n=0;n<5;n++) {
        const x=5+n*5.5, h=[5,8,11,7,4][n]*(.68+.32*Math.cos(phase-n*1.55));
        c.moveTo(x,17-h);
        c.lineTo(x,17+h);
      }
      c.stroke();
      c.save();
      c.translate(25,6);
      const k=.84+.16*Math.cos(phase);
      c.scale(k,k);
      c.fillStyle="white";
      c.fill(new Path2D("M0 -5 Q1 -1 5 0 Q1 1 0 5 Q-1 1 -5 0 Q-1 -1 0 -5Z"));
      c.restore();
    } else {
      const y=18-3.3*Math.cos(phase), w=8-1.3*Math.cos(phase);
      c.strokeStyle="#092c3c";
      c.lineWidth=3.6;
      c.beginPath();
      c.moveTo(16,y-12); c.lineTo(16,y);
      c.moveTo(10,y-6); c.lineTo(16,y); c.lineTo(22,y-6);
      c.moveTo(16-w,26); c.lineTo(16+w,26);
      c.stroke();
    }
    return canvas.toDataURL();
  }

  // If the owner supplied a video logo, sample just one animation cycle.
  function customFrame(video,i) {
    if (custom[i]) return custom[i];
    c.save();
    try {
      tile();
      c.clip();
      c.drawImage(video,0,0,32,32);
      return custom[i]=canvas.toDataURL();
    } catch {
      return frames[i];
    } finally {
      c.restore();
    }
  }
  function tick() {
    const v = !studio && document.querySelector("#brandMark.has-video video");
    const i = frame;
    frame = (i+1)%count;
    link.href = v && v.readyState >= 2 ? customFrame(v,i) : frames[i];
  }
  function stop() {
    clearInterval(timer);
    timer=undefined;
  }
  function sync() {
    if (quiet.matches || document.hidden) {
      stop();
      if (quiet.matches) link.remove();
      return;
    }
    if (timer!==undefined) return;
    for (let i=frames.length;i<count;i++) frames.push(draw(i));
    tick();
    if (!link.isConnected) document.head.appendChild(link);
    timer=setInterval(tick,studio ? 100 : 115);
  }
  document.addEventListener("visibilitychange",sync);
  window.addEventListener("pagehide",stop);
  window.addEventListener("pageshow",sync);
  quiet.addEventListener?.("change",sync);
  sync();
})();
