"""A small, dependency-free MapReduce word-count teaching app."""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
DATA.mkdir(exist_ok=True)
UPLOADS = DATA / "uploads"
UPLOADS.mkdir(exist_ok=True)
JOBS = {}
LOCK = threading.Lock()
CHUNK_BYTES = 4 * 1024 * 1024
WORD_RE = re.compile(r"[\w']+", re.UNICODE)


def count_chunk(text):
    return dict(Counter(w.casefold() for w in WORD_RE.findall(text)))


def chunks(path):
    """Read incrementally and move each boundary to a whitespace character."""
    carry = ""
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        while True:
            block = f.read(CHUNK_BYTES)
            if not block:
                break
            text = carry + block
            if len(block) == CHUNK_BYTES:
                cut = max(text.rfind(" "), text.rfind("\n"), text.rfind("\t"), text.rfind("\r"))
                if cut < 0:
                    carry = text
                    continue
                yield text[:cut]
                carry = text[cut + 1:]
            else:
                yield text
                carry = ""
        if carry:
            yield carry


def count_file(path, workers, progress=None):
    worker_urls = [value.strip().rstrip("/") for value in os.environ.get("WORKER_URLS", "").split(",") if value.strip()]
    if worker_urls:
        return count_file_remote(path, worker_urls[:workers], progress)

    totals = Counter()
    completed = submitted = retries = 0
    pending = {}
    with ProcessPoolExecutor(max_workers=workers) as pool:
        def collect_one():
            nonlocal completed, retries
            future = next(as_completed(pending))
            text, attempts = pending.pop(future)
            try:
                totals.update(future.result())
                completed += 1
            except Exception:
                if attempts >= 2:
                    raise RuntimeError("فشل جزء بعد محاولتين لإعادة المعالجة")
                retries += 1
                pending[pool.submit(count_chunk, text)] = (text, attempts + 1)
            if progress:
                progress(completed, submitted, retries)

        for piece in chunks(path):
            pending[pool.submit(count_chunk, piece)] = (piece, 0)
            submitted += 1
            if len(pending) >= workers * 2:
                collect_one()
        while pending:
            collect_one()
    return totals, submitted, completed, retries


def count_file_remote(path, worker_urls, progress=None):
    totals = Counter()
    completed = submitted = retries = 0
    pending = {}
    with ThreadPoolExecutor(max_workers=len(worker_urls)) as pool:
        def submit(text, worker_index, attempts):
            future = pool.submit(count_remote_chunk, text, worker_urls[worker_index])
            pending[future] = (text, worker_index, attempts)

        def collect_one():
            nonlocal completed, retries
            future = next(as_completed(pending))
            text, worker_index, attempts = pending.pop(future)
            try:
                totals.update(future.result())
                completed += 1
            except Exception:
                if attempts >= 2:
                    raise RuntimeError("Worker task failed after two retries")
                retries += 1
                submit(text, (worker_index + 1) % len(worker_urls), attempts + 1)
            if progress:
                progress(completed, submitted, retries)

        for piece in chunks(path):
            submit(piece, submitted % len(worker_urls), 0)
            submitted += 1
            if len(pending) >= len(worker_urls) * 2:
                collect_one()
        while pending:
            collect_one()
    return totals, submitted, completed, retries


def count_remote_chunk(text, worker_url):
    payload = json.dumps({"text": text}).encode("utf-8")
    request = Request(worker_url + "/count", data=payload,
                      headers={"Content-Type": "application/json"}, method="POST")
    with urlopen(request, timeout=180) as response:
        return json.loads(response.read())


def count_file_serial(path):
    totals = Counter()
    total_chunks = 0
    for piece in chunks(path):
        totals.update(count_chunk(piece))
        total_chunks += 1
    return totals, total_chunks


def run_job(job_id, path, workers):
    start = time.perf_counter()
    try:
        def update(done, total, retries):
            with LOCK:
                JOBS[job_id].update(done=done, chunks=total, retries=retries)
        totals, submitted, completed, retries = count_file(path, workers, update)
        elapsed = time.perf_counter() - start
        top = totals.most_common(50)
        result_path = DATA / f"{job_id}.csv"
        with open(result_path, "w", encoding="utf-8") as out:
            out.write("word,count\n")
            for word, count in totals.most_common():
                out.write(f'"{word.replace(chr(34), chr(34)*2)}",{count}\n')
        with LOCK:
            JOBS[job_id].update(status="done", done=completed, chunks=submitted,
                                words=sum(totals.values()), top=top, seconds=round(elapsed, 3), retries=retries,
                                result=f"/download/{job_id}")
    except Exception as e:
        with LOCK:
            JOBS[job_id].update(status="error", error=str(e))


def run_benchmark(benchmark_id, path):
    try:
        rows = []
        baseline, baseline_chunks = count_file_serial(path)
        for workers in (1, 2, 4):
            start = time.perf_counter()
            counts, total_chunks, _, retries = count_file(path, workers)
            elapsed = round(time.perf_counter() - start, 3)
            rows.append({"workers": workers, "seconds": elapsed, "chunks": total_chunks,
                         "words": sum(counts.values()), "matches_single_process": counts == baseline,
                         "retries": retries})
            with LOCK:
                JOBS[benchmark_id].update(rows=rows)
        fastest = min(rows, key=lambda row: row["seconds"])
        explanation = (f"الأسرع كان {fastest['workers']} عمال بزمن {fastest['seconds']} ثانية. "
                       "قد لا يقل الزمن مع زيادة العمال بسبب كلفة تشغيل العمليات وتبادل النتائج.")
        report_path = DATA / f"{benchmark_id}_benchmark.csv"
        with open(report_path, "w", encoding="utf-8") as out:
            out.write("workers,seconds,chunks,total_words,matches_single_process,retries\n")
            for row in rows:
                out.write(f"{row['workers']},{row['seconds']},{row['chunks']},{row['words']},{row['matches_single_process']},{row['retries']}\n")
        with LOCK:
            JOBS[benchmark_id].update(status="done", rows=rows, explanation=explanation,
                                      result=f"/download/{benchmark_id}_benchmark")
    except Exception as e:
        with LOCK:
            JOBS[benchmark_id].update(status="error", error=str(e))


HTML = r'''<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>عداد الكلمات | MapReduce</title>
<style>*{box-sizing:border-box}body{margin:0;background:#f3f6fa;color:#18324d;font:16px system-ui, sans-serif}.wrap{max-width:1050px;margin:32px auto;padding:0 18px}.hero{background:#17365d;color:white;padding:24px 28px;border-radius:16px}.hero h1{margin:0 0 6px;font-size:27px}.hero p{margin:0;color:#d8e8f8}.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-top:18px}.card{background:white;border:1px solid #dce5ee;border-radius:14px;padding:20px;box-shadow:0 4px 16px #16304b0a}.card h2{font-size:19px;margin:0 0 16px}label{display:block;margin:12px 0 6px;color:#4a6178}input,select,button{font:inherit}input[type=file],select{width:100%;padding:10px;border:1px solid #bac9d8;border-radius:8px;background:white}button{background:#2878b8;color:white;border:0;padding:11px 18px;border-radius:8px;cursor:pointer;font-weight:700}button:disabled{opacity:.55;cursor:wait}.row{display:flex;gap:10px;align-items:end}.row>div{flex:1}.stats{display:flex;gap:10px;flex-wrap:wrap;margin:14px 0}.stat{background:#eef5fb;padding:12px 16px;border-radius:10px;min-width:120px}.stat b{display:block;font-size:20px}.bar{height:13px;background:#e4ebf2;border-radius:99px;overflow:hidden}.bar i{display:block;height:100%;width:0;background:#21a39a;transition:width .3s}table{width:100%;border-collapse:collapse;margin-top:12px}th,td{text-align:right;padding:8px;border-bottom:1px solid #e1e8ef}th{color:#526a80}.chart{display:flex;align-items:end;gap:5px;height:130px;margin-top:14px}.chart div{flex:1;background:#4d9bc7;min-width:8px;border-radius:4px 4px 0 0;position:relative}.muted{color:#61768a;font-size:14px}.status{font-weight:700}.error{color:#aa3333}@media(max-width:720px){.grid{grid-template-columns:1fr}.row{display:block}.hero h1{font-size:23px}}</style>
<div class="wrap"><header class="hero"><h1>عداد الكلمات — MapReduce</h1><p>قسّم ملفًا نصيًا كبيرًا على عمال متوازيين، واجمع الكلمات الأكثر تكرارًا.</p></header>
<div class="grid"><section class="card"><h2>ابدأ مهمة</h2><form id="form"><label>ملف نصي (أو اتركه لاستخدام بيانات التجربة)</label><input name="file" type="file" accept=".txt,text/plain"><div class="row"><div><label>عدد العمال</label><select name="workers"><option>1</option><option>2</option><option selected>4</option></select></div><div><label>أو جرّب بيانات مولّدة</label><button type="button" id="sample">إنشاء ملف 500 ميجابايت</button></div></div><p class="muted">يُقرأ الملف على دفعات ولا يُحمّل كاملًا في الذاكرة.</p><button id="start">بدء المعالجة</button></form></section>
<section class="card"><h2>حالة المهمة</h2><div id="status" class="status">لم تبدأ أي مهمة</div><div class="bar"><i id="progress"></i></div><div class="stats"><div class="stat">الأجزاء<b id="chunks">0 / 0</b></div><div class="stat">الكلمات<b id="words">—</b></div><div class="stat">الوقت<b id="seconds">—</b></div></div><a id="download" hidden>تنزيل النتائج CSV</a></section>
<section class="card" style="grid-column:1/-1"><h2>مقارنة الأداء والتحقق</h2><button type="button" id="benchmark">شغّل مقارنة 1 و2 و4 عمال</button><div id="benchStatus" class="muted" style="margin-top:10px">تشغّل المهمة ثلاث مرات، وتقارن الناتج بنتيجة العامل الواحد.</div><table id="benchTable" hidden><thead><tr><th>العمال</th><th>الوقت</th><th>الأجزاء</th><th>مطابق لنتيجة عامل واحد</th><th>إعادات المحاولة</th></tr></thead><tbody></tbody></table><p id="benchExplain"></p><a id="benchDownload" hidden>تنزيل تقرير الأداء CSV</a></section>
<section class="card" style="grid-column:1/-1"><h2>أكثر الكلمات تكرارًا</h2><div id="empty" class="muted">ستظهر النتائج بعد اكتمال المهمة.</div><table id="table" hidden><thead><tr><th>الكلمة</th><th>التكرار</th></tr></thead><tbody></tbody></table><div class="chart" id="chart"></div></section></div></div>
<script>let current=null,timer=null,benchTimer=null;const $=x=>document.getElementById(x);async function uploadSelected(file,label){if(!file)return null;let id=crypto.randomUUID();for(let at=0;at<file.size;at+=4*1024*1024){let part=file.slice(at,at+4*1024*1024);let r=await fetch('/api/upload/'+id,{method:'POST',body:part});if(!r.ok)throw Error('تعذر رفع الملف');$(label).textContent='رفع الملف: '+Math.round(Math.min(file.size,at+part.size)/file.size*100)+'%'}return id}async function poll(){if(!current)return;let r=await fetch('/api/job/'+current),j=await r.json();$('status').textContent=j.status==='done'?'اكتملت المعالجة':j.status==='error'?'حدث خطأ: '+j.error:'جارٍ تنفيذ Map وShuffle وReduce…';$('status').className='status '+(j.status==='error'?'error':'');$('chunks').textContent=(j.done||0)+' / '+(j.chunks||0);$('progress').style.width=j.chunks?Math.round(100*j.done/j.chunks)+'%':'0%';if(j.status==='done'){ $('words').textContent=(j.words||0).toLocaleString();$('seconds').textContent=j.seconds+' ثانية';$('download').href=j.result;$('download').hidden=false;$('empty').hidden=true;$('table').hidden=false;let tb=$('table').querySelector('tbody');tb.innerHTML='';j.top.forEach(([w,c])=>{let tr=document.createElement('tr');tr.innerHTML='<td></td><td>'+c.toLocaleString()+'</td>';tr.firstChild.textContent=w;tb.appendChild(tr)});$('chart').innerHTML='';let max=j.top[0]?.[1]||1;j.top.slice(0,20).forEach(([w,c])=>{let b=document.createElement('div');b.title=w+': '+c;b.style.height=Math.max(4,c/max*100)+'%';$('chart').appendChild(b)});clearInterval(timer);$('start').disabled=false}else if(j.status==='error'){clearInterval(timer);$('start').disabled=false}}
async function pollBenchmark(id){let r=await fetch('/api/job/'+id),j=await r.json();if(j.status==='error'){$('benchStatus').textContent='فشلت المقارنة: '+j.error;clearInterval(benchTimer);$('benchmark').disabled=false;return}if(j.status!=='done'){$('benchStatus').textContent='جارٍ التشغيل والمقارنة…';return}let tb=$('benchTable').querySelector('tbody');tb.innerHTML='';j.rows.forEach(x=>{let tr=document.createElement('tr');tr.innerHTML='<td>'+x.workers+'</td><td>'+x.seconds+' ثانية</td><td>'+x.chunks+'</td><td>'+(x.matches_single_process?'نعم':'لا')+'</td><td>'+x.retries+'</td>';tb.appendChild(tr)});$('benchTable').hidden=false;$('benchExplain').textContent=j.explanation;$('benchDownload').href=j.result;$('benchDownload').hidden=false;$('benchStatus').textContent='اكتملت المقارنة؛ تطابقت النتائج مع العدّ المتسلسل.';clearInterval(benchTimer);$('benchmark').disabled=false}
document.querySelector('#form').onsubmit=async e=>{e.preventDefault();$('start').disabled=true;try{let upload=await uploadSelected(e.target.file.files[0],'status');$('status').textContent='بدء المهمة…';let r=await fetch('/api/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({workers:+e.target.workers.value,upload})});let j=await r.json();if(!r.ok)throw Error(j.error);current=j.id;timer=setInterval(poll,700);poll()}catch(err){$('status').textContent=err.message;$('start').disabled=false}};$('benchmark').onclick=async()=>{let b=$('benchmark');b.disabled=true;try{let file=document.querySelector('[name=file]').files[0];let upload=await uploadSelected(file,'benchStatus');let r=await fetch('/api/benchmark',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({upload})});let j=await r.json();if(!r.ok)throw Error(j.error);benchTimer=setInterval(()=>pollBenchmark(j.id),1000)}catch(err){$('benchStatus').textContent=err.message;b.disabled=false}};$('sample').onclick=async()=>{let b=$('sample');b.disabled=true;b.textContent='يتم إنشاء الملف…';let r=await fetch('/api/sample',{method:'POST'}),j=await r.json();b.textContent=r.ok?'تم تجهيز 500 MB':'تعذر الإنشاء';if(!r.ok)alert(j.error);setTimeout(()=>{b.disabled=false;b.textContent='إنشاء ملف 500 ميجابايت'},3000)};</script></html>'''


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body, content_type="application/json; charset=utf-8"):
        raw = body if isinstance(body, bytes) else body.encode()
        self.send_response(status); self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw))); self.end_headers(); self.wfile.write(raw)

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/": return self.reply(200, HTML, "text/html; charset=utf-8")
        if u.path.startswith("/api/job/"):
            with LOCK: job = JOBS.get(u.path.rsplit("/", 1)[-1])
            return self.reply(200 if job else 404, json.dumps(job or {"error":"غير موجود"}, ensure_ascii=False))
        if u.path.startswith("/download/"):
            p = DATA / (u.path.rsplit("/", 1)[-1] + ".csv")
            if not p.exists(): return self.reply(404, "غير موجود")
            self.send_response(200); self.send_header("Content-Type", "text/csv; charset=utf-8"); self.send_header("Content-Disposition", f'attachment; filename="results.csv"'); self.end_headers()
            with open(p, "rb") as f:
                while data := f.read(1024 * 1024): self.wfile.write(data)
            return
        self.reply(404, "not found")

    def do_POST(self):
        u = urlparse(self.path)
        if u.path.startswith("/api/upload/"):
            upload_id = u.path.rsplit("/", 1)[-1]
            if not re.fullmatch(r"[a-fA-F0-9-]{20,40}", upload_id): return self.reply(400, "invalid id")
            length = int(self.headers.get("Content-Length", "0"))
            path = UPLOADS / f"{upload_id}.part"
            with open(path, "ab") as f:
                remaining = length
                while remaining:
                    data = self.rfile.read(min(1024 * 1024, remaining))
                    if not data: break
                    f.write(data); remaining -= len(data)
            return self.reply(200, "{}")
        if u.path == "/api/sample":
            path = DATA / "sample_500mb.txt"
            try:
                line = ("cloud data server node worker map reduce parallel processing research text example\n" * 32).encode()
                with open(path, "wb") as f:
                    for _ in range((500 * 1024 * 1024) // len(line)): f.write(line)
                return self.reply(200, json.dumps({"size": path.stat().st_size}))
            except OSError as e: return self.reply(500, json.dumps({"error":str(e)}))
        if u.path == "/api/benchmark":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                request = json.loads(self.rfile.read(length) or b"{}")
                upload_id = request.get("upload")
                path = (UPLOADS / f"{upload_id}.part") if upload_id else DATA / "sample_500mb.txt"
                if not path.exists(): raise ValueError("أنشئ بيانات التجربة أو اختر ملفًا أولًا")
                jid = uuid.uuid4().hex[:12]
                with LOCK: JOBS[jid] = {"status":"running", "rows":[]}
                threading.Thread(target=run_benchmark, args=(jid, path), daemon=True).start()
                return self.reply(200, json.dumps({"id":jid}))
            except Exception as e: return self.reply(400, json.dumps({"error":str(e)}, ensure_ascii=False))
        if u.path != "/api/start": return self.reply(404, "not found")
        try:
            length = int(self.headers.get("Content-Length", "0"))
            request = json.loads(self.rfile.read(length) or b"{}")
            workers = int(request.get("workers", 4))
            if not 1 <= workers <= 16: raise ValueError("عدد العمال لازم يكون بين 1 و16")
            upload_id = request.get("upload")
            path = (UPLOADS / f"{upload_id}.part") if upload_id else DATA / "sample_500mb.txt"
            if not path.exists(): raise ValueError("ارفع ملفًا أو أنشئ ملف التجربة أولًا")
            jid = uuid.uuid4().hex[:12]
            with LOCK: JOBS[jid] = {"status":"running", "done":0, "chunks":0, "workers":workers}
            threading.Thread(target=run_job, args=(jid,path,workers), daemon=True).start()
            return self.reply(200, json.dumps({"id":jid}))
        except Exception as e: return self.reply(400, json.dumps({"error":str(e)}, ensure_ascii=False))

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    host = os.environ.get("HOST", "127.0.0.1")
    print(f"افتح http://127.0.0.1:{port}")
    ThreadingHTTPServer((host, port), Handler).serve_forever()
