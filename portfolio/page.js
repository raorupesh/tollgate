const stages=[
  [
    "Receive",
    "HTTP or gRPC",
    "I accept OTLP over HTTP on port 4318 or gRPC on 4317. HTTP supports JSON and protobuf. I limit the expanded request to 4 MiB by default."
  ],
  [
    "Admit",
    "Auth & quotas",
    "I map bearer tokens to tenants and reserve span quotas. A full queue releases the reservation and returns a retry hint."
  ],
  [
    "Queue",
    "Bounded work",
    "The reference queue accepts up to 1,024 requests or 200,000 queued spans, whichever fills first. Workers take requests from this queue."
  ],
  [
    "Redact",
    "Sensitive fields",
    "I remove configured headers and mask prompts before I split a request into spans. Shared resource attributes only need processing once."
  ],
  [
    "Sample",
    "Trace ID shards",
    "I route each trace to one shard. A late error can change a cached drop to keep. Earlier discarded spans are gone."
  ],
  [
    "Batch",
    "Regroup spans",
    "I rebuild resource and scope groups, flushing at 8,192 spans, approximately 3 MiB or one second in the example configuration."
  ],
  [
    "Export",
    "Send or replay",
    "Each backend gets a queue and retry policy. I can spill eligible batches to disk and replay them when the destination recovers."
  ]
];
const nodes=document.querySelectorAll('.nodes button');
nodes.forEach((button,i)=>button.onclick=()=>{
  nodes.forEach(b=>b.setAttribute('aria-pressed',b===button));
  document.querySelector('#explain h3').textContent=stages[i][1];
  document.querySelector('#explain p').textContent=stages[i][2];
});
const datasets=[[["Allocations per request","25,646","14,143","45% fewer"],["Allocated bytes","964 KB","823 KB","15% fewer"],["Spans per second","75,500","88,700","17% higher"],["String scan time","1,507 ns","422 ns","3.6× faster"],["String allocations","10","0","Zero on test input"]],[["1","191,584","221,101","Run variation"],["2","193,972","229,460","1.2×"],["4","191,851","266,411","1.4×"],["8","186,550","306,900","1.6×"]]];
const tabs=document.querySelectorAll('.toolbar button');
function plot(index){
  tabs.forEach((b,i)=>b.setAttribute('aria-pressed',i===index));
  const labels=index?['Single lock','Automatic sharding']:['Before','After'];
  const desc=index?'Parallel Add throughput in spans per second. All groups share a scale.':'Single-core processing and string checks. Each pair has its own scale.';
  const rows=datasets[index].map(([name,a,b,delta])=>{
    const value=s=>parseFloat(s.replaceAll(',',''));
    const max=index?306900:Math.max(value(a),value(b));
    const bars=[a,b].map((s,i)=>'<div class="row"><span>'+labels[i]+'</span><svg aria-hidden="true"><rect width="'+100*value(s)/max+'%" height="100%"/></svg><b>'+s+'</b></div>').join('');
    return '<div class="pair"><strong>'+(index?'GOMAXPROCS = ':'')+name+'</strong><em>'+delta+'</em>'+bars+'</div>';
  });
  document.querySelector('#chart').innerHTML='<p>'+desc+'</p>'+rows.join('');
}
tabs.forEach((b,i)=>b.onclick=()=>plot(i));
plot(0);

// Pages can return the full MP4 with no seekable ranges. Use the local
// response as a seekable source when the browser cannot seek natively.
const demo = document.querySelector('video');
async function enableSeeking() {
  const canSeek = () => demo.seekable.length && demo.seekable.end(0) > 0;
  if (location.protocol !== 'https:' || canSeek()) return;
  const original = demo.currentSrc;
  try {
    const response = await fetch(original, {cache: 'force-cache', mode: 'same-origin'});
    if (response.status !== 200 || !response.headers.get('content-type')?.startsWith('video/mp4')) return;
    const file = await response.blob();
    if (canSeek() || demo.currentSrc !== original || !demo.paused || demo.currentTime) return;
    const local = URL.createObjectURL(file);
    demo.addEventListener('error', () => {
      URL.revokeObjectURL(local);
      demo.src = original;
    }, {once:true});
    demo.src = local;
  } catch {
    // Native playback and the download link remain available.
  }
}
if (demo.readyState >= 1) enableSeeking();
else demo.addEventListener('loadedmetadata', enableSeeking, {once:true});
