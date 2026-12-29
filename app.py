"""vid2gif: upload a video once, then size and convert it as often as you like.

Flow: POST /upload stores the video, POST /jobs starts a conversion of it, the
page polls GET /jobs/<id>, and GET /jobs/<id>/result hands over the file.

Each upload has at most one active job; starting another cancels it. State is
in memory, so run this as a single process.
"""
import io
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import threading
import time
import uuid

from flask import Flask, jsonify, make_response, request, send_file, send_from_directory
from werkzeug.utils import secure_filename

app = Flask(__name__, static_folder='static')

UPLOAD_FOLDER = os.environ.get('UPLOAD_FOLDER', '/app/uploads')
ALLOWED_EXTENSIONS = {'mp4', 'mov', 'avi', 'mkv', 'webm', 'wmv', 'flv', 'm4v'}

MIN_WIDTH, MAX_WIDTH = 120, 960
# GIF times frames in 1/100 s. Players slow down anything under 2/100, so 50 is
# the fastest that plays at the right speed.
MAX_FPS = {'gif': 50, 'webm': 60}
UPLOAD_TTL = 60 * 60          # delete an upload this long after its last use
FFMPEG_TIMEOUT = 300          # seconds, per FFmpeg run
KEEP_RESULTS = 6              # finished conversions kept per upload
MAX_CONVERSIONS = 2           # FFmpeg pipelines running at once

# Without being asked, only clips this short, and results this small, are
# converted in full. Anything else stops at the sampled estimate.
AUTO_MAX_SECONDS = 60
AUTO_MAX_BYTES = 60_000_000

# "Fit" lands in this share of the limit: under it with a little to spare.
FIT_LOW, FIT_AIM, FIT_HIGH = 0.90, 0.95, 0.99
FIT_ATTEMPTS = 6

SCALE = 'fps={fps},scale={width}:-1:flags=lanczos'
PALETTEGEN = 'palettegen=stats_mode=diff'
PALETTEUSE = 'paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle'
VP9 = ['-c:v', 'libvpx-vp9', '-crf', '30', '-b:v', '0', '-row-mt', '1']
OPUS_BITRATE = 128_000

uploads = {}
jobs = {}
lock = threading.RLock()
slots = threading.BoundedSemaphore(MAX_CONVERSIONS)


class ConversionError(Exception):
    """A failure whose message is fit to show to the user."""


class Cancelled(Exception):
    pass


class Upload:
    def __init__(self, uid, folder, path, name):
        self.id, self.folder, self.path, self.name = uid, folder, path, name
        self.last_used = time.time()
        self.info = {}
        self.estimates = {}   # settings key -> (low, mid, high) bytes
        self.results = {}     # settings key -> (path, bytes), oldest first
        self.job = None


class Job:
    def __init__(self, upload, settings, full=False, fit_bytes=None):
        self.id = uuid.uuid4().hex
        self.upload, self.settings = upload, settings
        self.full, self.fit_bytes = full, fit_bytes
        self.state = 'queued'
        self.progress = 0.0
        self.attempt = 0
        self.estimate = None
        self.result = None    # (path, bytes)
        self.error = None
        self.cancelled = False
        self.proc = None

    def cancel(self):
        with lock:
            self.cancelled = True
            if self.proc:
                self.proc.kill()

    def check(self):
        if self.cancelled:
            raise Cancelled()

    def status(self):
        out = {'id': self.id, 'state': self.state, 'progress': round(self.progress, 3),
               'attempt': self.attempt, 'width': self.settings['width'], 'error': self.error}
        if self.estimate:
            out['estimate'] = dict(zip(('low', 'mid', 'high'), map(round, self.estimate)))
        if self.result:
            out['bytes'] = self.result[1]
        return out


# --- FFmpeg ------------------------------------------------------------------

def run_ffmpeg(job, args, seconds=None, span=(0, 0)):
    """Run FFmpeg so it can be cancelled, moving job.progress across `span`."""
    cmd = ['ffmpeg', '-y', '-nostdin', '-v', 'error', '-progress', 'pipe:1', *map(str, args)]
    with lock:
        job.check()
        job.proc = proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors='replace')
    timed_out = threading.Event()
    timer = threading.Timer(FFMPEG_TIMEOUT, lambda: (timed_out.set(), proc.kill()))
    timer.start()
    messages = []
    try:
        for line in proc.stdout:
            key, _, value = line.strip().partition('=')
            if key == 'out_time_us' and seconds and value.isdigit():
                done = min(1, int(value) / 1e6 / seconds)
                job.progress = span[0] + (span[1] - span[0]) * done
            elif not re.fullmatch(r'[a-z0-9_]+', key):
                messages.append(line)
        proc.wait()
    finally:
        timer.cancel()
        with lock:
            job.proc = None
    job.check()
    if timed_out.is_set():
        raise ConversionError(f'Conversion timed out ({FFMPEG_TIMEOUT}s limit)')
    if proc.returncode != 0:
        raise ConversionError('Conversion failed: ' + ''.join(messages)[-500:])


def probe(path):
    out = subprocess.run(
        ['ffprobe', '-v', 'error', '-show_streams', '-show_format', '-of', 'json', path],
        capture_output=True, text=True, timeout=60)
    data = json.loads(out.stdout or '{}')
    streams = data.get('streams', [])
    video = next((s for s in streams if s.get('codec_type') == 'video'), None)
    if out.returncode != 0 or not video:
        raise ConversionError('That file has no readable video in it')
    width, height = video['width'], video['height']
    # Phones store portrait video sideways plus a rotation flag.
    rotation = next((s['rotation'] for s in video.get('side_data_list', []) if 'rotation' in s), 0)
    if round(abs(float(rotation))) % 180 == 90:
        width, height = height, width
    duration = float(data['format'].get('duration') or video.get('duration') or 0)
    # The average, because r_frame_rate can be nonsense for variable frame rates.
    frames, _, per = video.get('avg_frame_rate', '0/0').partition('/')
    fps = round(int(frames) / int(per), 2) if int(per or 0) else 0
    return {'width': width, 'height': height, 'duration': duration, 'fps': fps,
            'audio': any(s.get('codec_type') == 'audio' for s in streams)}


def encode(job, settings, output, span=(0, 1)):
    """Convert the clip for real. Returns the size in bytes."""
    clip = ['-ss', settings['start'], '-t', settings['duration'], '-i', job.upload.path]
    scale = SCALE.format(**settings)
    seconds, (begin, end) = settings['duration'], span
    if settings['format'] == 'gif':
        palette = os.path.join(job.upload.folder, f'{job.id}_palette.png')
        middle = begin + (end - begin) * 0.4
        try:
            run_ffmpeg(job, [*clip, '-vf', f'{scale},{PALETTEGEN}', palette])
            job.progress = middle
            run_ffmpeg(job, [*clip, '-i', palette,
                             '-lavfi', f'{scale} [x]; [x][1:v] {PALETTEUSE}', output],
                       seconds, (middle, end))
        finally:
            remove(palette)
    else:
        run_ffmpeg(job, [*clip, '-vf', scale, *VP9, '-c:a', 'libopus', '-b:a', OPUS_BITRATE,
                         output], seconds, span)
    return os.path.getsize(output)


def sample(job, settings):
    """Estimate the output size by converting short pieces spread over the clip.

    Most frames store only what changed since the previous one, while the first
    frame of a piece is stored whole. So the two are measured separately: one
    whole frame, plus the average change times the number of frames.

    Returns (low, mid, high) bytes, or None if converting it all is as cheap.
    """
    duration, fps = settings['duration'], settings['fps']
    pieces = 4 if duration <= 15 else 8
    frames = max(3, math.ceil(fps * 0.5))
    if pieces * frames / fps > duration * 0.6:
        return None

    folder = os.path.join(job.upload.folder, f'{job.id}_sample')
    os.makedirs(folder)
    try:
        # One piece at a time: opening a 4K video eight times over at once
        # takes gigabytes of memory.
        names = []
        for i in range(pieces):
            start = settings['start'] + (i + 0.5) * duration / pieces - frames / fps / 2
            name = f'{i}.mkv'
            run_ffmpeg(job, ['-ss', f'{start:.3f}', '-t', (frames + 1) / fps, '-i', job.upload.path,
                             '-an', '-vf', SCALE.format(**settings), '-frames:v', frames,
                             '-c:v', 'ffv1', '-pix_fmt', 'bgr0', os.path.join(folder, name)])
            names.append(name)
        listing = os.path.join(folder, 'list.txt')
        with open(listing, 'w') as f:
            f.writelines(f"file '{n}'\n" for n in names)
        joined = ['-f', 'concat', '-i', listing]
        output = os.path.join(folder, 'sample.' + settings['format'])
        if settings['format'] == 'gif':
            palette = os.path.join(folder, 'palette.png')
            run_ffmpeg(job, [*joined, '-vf', PALETTEGEN, palette])
            run_ffmpeg(job, [*joined, '-i', palette, '-lavfi', PALETTEUSE, output])
        else:
            run_ffmpeg(job, [*joined, *VP9, '-pix_fmt', 'yuv420p', output])
        packets = subprocess.run(
            ['ffprobe', '-v', 'error', '-select_streams', 'v:0', '-show_entries', 'packet=size',
             '-of', 'csv=p=0', output], capture_output=True, text=True, timeout=60).stdout
    finally:
        shutil.rmtree(folder, ignore_errors=True)

    sizes = [int(n) for n in re.findall(r'\d+', packets)]
    groups = [sizes[i:i + frames] for i in range(0, len(sizes), frames)]
    groups = [g for g in groups if len(g) > 1]
    if not groups:
        return None
    whole = statistics.mean(g[0] for g in groups)
    changes = [statistics.mean(g[1:]) for g in groups]
    change = statistics.mean(changes)
    mid = whole + change * (round(duration * fps) - 1)
    # The more the pieces differ from each other, the less certain the total.
    spread = 0
    if len(changes) > 1 and change:
        # Fewer pieces say less about the rest, so they get a wider range.
        doubt = 2.4 if len(changes) <= 4 else 1.9
        spread = doubt * statistics.stdev(changes) / math.sqrt(len(changes)) / change
    margin = min(0.6, max(0.12 if settings['format'] == 'gif' else 0.5, spread))
    audio = 0
    if settings['format'] == 'webm' and job.upload.info['audio']:
        audio = OPUS_BITRATE / 8 * duration
    return mid * (1 - margin) + audio, mid + audio, mid * (1 + margin) + audio


# --- Jobs --------------------------------------------------------------------

def settings_key(settings):
    return tuple(sorted(settings.items()))


def estimate(job, settings):
    key = settings_key(settings)
    if key not in job.upload.estimates:
        job.upload.estimates[key] = sample(job, settings)
    return job.upload.estimates[key]


def convert_cached(job, settings, span=(0, 1)):
    """Convert, or reuse an earlier conversion with the same settings."""
    upload, key = job.upload, settings_key(settings)
    with lock:
        found = upload.results.pop(key, None)
        if found:
            upload.results[key] = found   # now the most recently used
            return found
    output = os.path.join(upload.folder, f"{uuid.uuid4().hex}.{settings['format']}")
    try:
        found = (output, encode(job, settings, output, span))
    except BaseException:
        remove(output)
        raise
    with lock:
        upload.results[key] = found
        while len(upload.results) > KEEP_RESULTS:
            remove(upload.results.pop(next(iter(upload.results)))[0])
    return found


def next_width(tries, aim):
    """Pick a width to try next, from {width: bytes} measured so far."""
    width, size = min(tries.items(), key=lambda t: abs(math.log(t[1] / aim)))
    power = 1.85   # size grows a little slower than the pixel count
    others = [t for t in tries.items() if t[0] != width]
    if others:
        w, s = min(others, key=lambda t: abs(math.log(t[1] / aim)))
        power = min(2.5, max(1.0, math.log(s / size) / math.log(w / width)))
    return width * (aim / size) ** (1 / power)


def fit(job):
    """Find the largest width whose real, converted size is under the limit."""
    limit, settings = job.fit_bytes, job.settings
    # Going wider than the source only makes the file bigger, not sharper.
    widest = max(MIN_WIDTH, min(MAX_WIDTH, job.upload.info['width'] // 2 * 2))
    too_big = ConversionError(
        f"Can't get this under {limit / 1e6:g} MB, even at {MIN_WIDTH}px wide. "
        'Trim it shorter or lower the FPS.')

    def even(width):
        return max(MIN_WIDTH, min(widest, round(width / 2) * 2))

    width = even(settings['width'])
    job.state = 'sampling'
    guess = estimate(job, {**settings, 'width': width})
    if guess:
        wanted = next_width({width: guess[1]}, limit * FIT_AIM)
        if wanted < MIN_WIDTH * 0.5:   # hopeless, so don't spend minutes proving it
            raise too_big
        width = even(wanted)

    job.state = 'converting'
    tries, best = {}, None
    while len(tries) < FIT_ATTEMPTS:
        job.attempt = len(tries) + 1
        job.progress = 0
        job.settings = {**settings, 'width': width}
        found = convert_cached(job, job.settings)
        tries[width] = found[1]
        if found[1] <= limit * FIT_HIGH and (not best or width > best[0]):
            best = (width, found)
        if best and best[0] == width and (found[1] >= limit * FIT_LOW or width == widest):
            break
        if not best and width == MIN_WIDTH:
            raise too_big
        # Stay strictly between the widest that fits and the narrowest that doesn't.
        over = min((w for w, s in tries.items() if s > limit * FIT_HIGH), default=widest + 2)
        under = best[0] if best else MIN_WIDTH - 2
        if over - under <= 2:
            break
        width = min(over - 2, max(under + 2, even(next_width(tries, limit * FIT_AIM))))
    if not best:
        raise too_big
    job.settings = {**settings, 'width': best[0]}
    # It may have been dropped from the cache by the later attempts.
    return best[1] if os.path.exists(best[1][0]) else convert_cached(job, job.settings)


def run_job(job):
    try:
        while not slots.acquire(timeout=0.2):
            job.check()
        try:
            if job.fit_bytes:
                job.result = fit(job)
            else:
                cached = settings_key(job.settings) in job.upload.results
                if not cached:
                    job.state = 'sampling'
                    job.estimate = estimate(job, job.settings)
                    if not job.full and (
                            job.settings['duration'] > AUTO_MAX_SECONDS
                            or (job.estimate and job.estimate[0] > AUTO_MAX_BYTES)):
                        job.state = 'estimated'
                        return
                job.state = 'converting'
                job.result = convert_cached(job, job.settings)
            job.progress = 1
            job.state = 'done'
        finally:
            slots.release()
    except Cancelled:
        job.state = 'cancelled'
    except Exception as e:
        if job.cancelled:
            job.state = 'cancelled'
            return
        if not isinstance(e, ConversionError):
            app.logger.exception('Job failed')
        job.error = str(e)
        job.state = 'error'


# --- Files -------------------------------------------------------------------

def remove(path):
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def extension_of(filename):
    return filename.rsplit('.', 1)[-1].lower() if '.' in filename else ''


def new_upload(filename, save):
    """Store a video in its own folder; `save(path)` writes the data."""
    extension = extension_of(filename)
    if extension not in ALLOWED_EXTENSIONS:
        raise ConversionError('Unsupported file type')
    uid = uuid.uuid4().hex
    folder = os.path.join(UPLOAD_FOLDER, uid)
    os.makedirs(folder)
    try:
        upload = Upload(uid, folder, os.path.join(folder, f'input.{extension}'),
                        os.path.splitext(secure_filename(filename))[0] or 'video')
        save(upload.path)
        upload.info = probe(upload.path)
    except BaseException:
        shutil.rmtree(folder, ignore_errors=True)
        raise
    with lock:
        uploads[uid] = upload
    return upload


def delete_upload(uid):
    with lock:
        upload = uploads.pop(uid, None)
        if not upload:
            return
        for job in [j for j in jobs.values() if j.upload is upload]:
            job.cancel()
            del jobs[job.id]
    shutil.rmtree(upload.folder, ignore_errors=True)


def delete_expired():
    while True:
        time.sleep(60)
        with lock:
            old = [u.id for u in uploads.values() if time.time() - u.last_used > UPLOAD_TTL]
        for uid in old:
            delete_upload(uid)


def start_up():
    """Clear what an earlier run left behind, then keep clearing old uploads."""
    os.makedirs(UPLOAD_FOLDER, exist_ok=True)
    for name in os.listdir(UPLOAD_FOLDER):
        if re.fullmatch(r'[0-9a-f]{32}', name):
            shutil.rmtree(os.path.join(UPLOAD_FOLDER, name), ignore_errors=True)
    threading.Thread(target=delete_expired, daemon=True).start()


# --- Routes ------------------------------------------------------------------

def read_settings(form, info):
    """Validate conversion settings. Raises ValueError if they make no sense."""
    start = float(form.get('start_time') or 0)
    rest = info['duration'] - start if info['duration'] else math.inf
    duration = min(float(form.get('duration') or math.inf), rest)
    if not math.isfinite(start) or not math.isfinite(duration) or start < 0 or duration <= 0:
        raise ValueError('bad trim')
    output_format = str(form.get('format', 'gif')).lower()
    if output_format not in MAX_FPS:
        output_format = 'gif'
    return {
        'fps': max(1, min(MAX_FPS[output_format], int(form.get('fps', 10)))),
        'width': max(16, min(1920, int(form.get('width', 480)))),
        'start': round(start, 2),
        'duration': round(max(duration, 0.05), 2),
        'format': output_format,
    }


def find_job(job_id):
    with lock:
        job = jobs.get(job_id)
        if job:
            job.upload.last_used = time.time()
        return job


@app.errorhandler(ConversionError)
def conversion_error(e):
    return jsonify({'error': str(e)}), 400


@app.route('/')
def index():
    return send_from_directory('static', 'index.html')


@app.route('/upload', methods=['POST'])
def upload_video():
    """The request body is the raw file, so it streams straight to disk."""
    def save(path):
        with open(path, 'wb') as f:
            shutil.copyfileobj(request.stream, f, 1024 * 1024)

    upload = new_upload(request.args.get('name', ''), save)
    return jsonify({'id': upload.id, **upload.info})


@app.route('/upload/<uid>/delete', methods=['POST'])
def drop_upload(uid):
    delete_upload(uid)
    return '', 204


@app.route('/jobs', methods=['POST'])
def start_job():
    form = request.get_json(silent=True)
    if not isinstance(form, dict):
        return jsonify({'error': 'Invalid parameters'}), 400
    with lock:
        upload = uploads.get(form.get('upload'))
        if not upload:
            return jsonify({'error': 'Upload expired'}), 404
        try:
            settings = read_settings(form, upload.info)
            fit_bytes = int(form['fit_bytes']) if form.get('fit_bytes') else None
            if fit_bytes is not None and fit_bytes < 100_000:
                raise ValueError('limit too small')
        except (ValueError, TypeError, OverflowError):
            return jsonify({'error': 'Invalid parameters'}), 400
        upload.last_used = time.time()
        if upload.job:
            upload.job.cancel()
            jobs.pop(upload.job.id, None)
        job = upload.job = Job(upload, settings, bool(form.get('full')), fit_bytes)
        jobs[job.id] = job
    threading.Thread(target=run_job, args=(job,), daemon=True).start()
    return jsonify(job.status())


@app.route('/jobs/<job_id>')
def job_status(job_id):
    job = find_job(job_id)
    if not job:
        return jsonify({'error': 'Job expired'}), 404
    return jsonify(job.status())


@app.route('/jobs/<job_id>/cancel', methods=['POST'])
def cancel_job(job_id):
    job = find_job(job_id)
    if job:
        job.cancel()
    return '', 204


@app.route('/jobs/<job_id>/result')
def job_result(job_id):
    job = find_job(job_id)
    if not job or not job.result or not os.path.exists(job.result[0]):
        return jsonify({'error': 'Result expired'}), 404
    output_format = job.settings['format']
    return send_file(job.result[0],
                     mimetype='image/gif' if output_format == 'gif' else 'video/webm',
                     download_name=f'{job.upload.name}.{output_format}')


@app.route('/convert', methods=['POST'])
def convert():
    """One-shot upload and convert, for scripts. The page doesn't use it."""
    file = request.files.get('file')
    if not file or not file.filename:
        return jsonify({'error': 'No file provided'}), 400
    upload = new_upload(file.filename, file.save)
    try:
        try:
            settings = read_settings(request.form, upload.info)
        except (ValueError, OverflowError):
            return jsonify({'error': 'Invalid parameters'}), 400
        with slots:
            path, size = convert_cached(Job(upload, settings, full=True), settings)
        with open(path, 'rb') as f:
            data = io.BytesIO(f.read())
    finally:
        delete_upload(upload.id)
    name = f"{upload.name}.{settings['format']}"
    response = make_response(send_file(
        data, mimetype='image/gif' if settings['format'] == 'gif' else 'video/webm',
        download_name=name))
    response.headers['X-File-Size-MB'] = str(round(size / 1e6, 2))
    response.headers['X-File-Name'] = name
    response.headers['X-Format'] = settings['format']
    return response


if __name__ == '__main__':
    start_up()
    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)
