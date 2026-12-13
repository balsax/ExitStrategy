#!/usr/bin/env python3
"""Claude web panel for the Exit Strategy dashboard (siloed addition 2026-12-13).

A small separate service (user unit claude-web.service, 127.0.0.1:5020) that runs
Claude Code headless (`claude -p`) in ~/dashboard-dev, so the project can be changed
from Diagnostics > Claude. The dashboard reaches it through /api/tools/claude/
(ADMIN_TOOLS in dashboard_api.py). Separate on purpose: restarting or breaking the
dashboard does not kill a running request, and this page keeps its own state.

Safety:
  - Sign-in with the Linux password (PAM), same as the Console tab. Session cookie
    (HttpOnly, SameSite=Strict), 12 h; 5 failed sign-ins lock it for 5 minutes.
  - Claude gets file edits plus a short list of read-only / git / compile commands.
    No sudo: the dashboard is restarted only by the user's own "Restart dashboard"
    button, after a compile check.
  - Every request starts with a git checkpoint commit; "Undo last request" resets
    the repo to it.
To back out: stop + disable claude-web.service, delete this folder, the 'claude'
line in ADMIN_TOOLS and the "Claude panel" blocks in static-src/index.html.
"""
import json
import os
import secrets
import signal
import subprocess
import threading
import time

import pam
from flask import Flask, Response, jsonify, request, send_from_directory

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
STATE_DIR = os.path.expanduser('~/.local/share/claude-web')
STATE_FILE = os.path.join(STATE_DIR, 'state.json')
CLAUDE = os.path.expanduser('~/.local/bin/claude')
USER = os.environ.get('USER') or 'mikemc'
SESSION_S = 12 * 3600
MAX_EVENTS = 2000

ALLOWED_TOOLS = [
    'Read', 'Edit', 'Write', 'Glob', 'Grep', 'TodoWrite',
    'Bash(git status:*)', 'Bash(git diff:*)', 'Bash(git log:*)', 'Bash(git show:*)',
    'Bash(git add:*)', 'Bash(git commit:*)',
    'Bash(python3 -m py_compile:*)', 'Bash(node --check:*)',
    'Bash(ls:*)', 'Bash(grep:*)', 'Bash(head:*)', 'Bash(tail:*)', 'Bash(wc:*)', 'Bash(cp:*)',
    'Bash(systemctl status:*)', 'Bash(systemctl --user status:*)',
    'Bash(journalctl:*)', 'Bash(curl -s http://127.0.0.1:*)', 'Bash(mosquitto_sub:*)',
]
DISALLOWED_TOOLS = ['Bash(sudo:*)', 'Bash(git push:*)', 'Bash(git reset:*)', 'Bash(rm:*)']
SYSTEM_NOTE = (
    "You are driven from the boat dashboard's Diagnostics > Claude panel by the boat's owner. "
    "This repo IS the live dashboard (see CLAUDE.md). There are no permission prompts: tools "
    "outside your allowlist are refused, so say what you could not do. Keep changes siloed and "
    "additive. Page edits (static-src/index.html) go live on the next page load. Python edits "
    "need a restart: never try to restart anything yourself; run python3 -m py_compile on "
    "changed Python files, then tell the user to press 'Restart dashboard' in this panel. "
    "The panel already made a git checkpoint before this request (its 'Undo' button resets to it). "
    "Keep replies short: the user may be reading on a phone."
)

app = Flask(__name__)
lock = threading.Lock()
sessions = {}                      # token -> expiry
fails = {'n': 0, 'until': 0.0}
run = {'proc': None, 'busy': False, 'started': 0.0}


def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {'session_id': None, 'events': [], 'seq': 0, 'checkpoint': None}


state = load_state()
state.setdefault('events', [])
state.setdefault('seq', 0)


def save_state():
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = STATE_FILE + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(state, f)
    os.replace(tmp, STATE_FILE)


def add_event(kind, **data):
    with lock:
        state['seq'] += 1
        state['events'].append({'seq': state['seq'], 't': time.time(), 'kind': kind, **data})
        del state['events'][:-MAX_EVENTS]
        save_state()


def git(*args, check=False):
    r = subprocess.run(['git', *args], cwd=REPO, capture_output=True, text=True, timeout=60)
    if check and r.returncode:
        raise RuntimeError(r.stderr.strip() or r.stdout.strip())
    return r.stdout.strip()


def authed():
    tok = request.cookies.get('cw_session')
    exp = sessions.get(tok or '')
    if exp and exp > time.time():
        return True
    sessions.pop(tok or '', None)
    return False


@app.before_request
def gate():
    if request.path in ('/', '/api/login', '/api/whoami'):
        return None
    if not authed():
        return jsonify({'error': 'sign in first'}), 401
    if request.method == 'POST' and request.headers.get('X-Requested-With') != 'claude-web':
        return jsonify({'error': 'bad request'}), 400   # cheap CSRF guard on top of SameSite
    return None


@app.route('/')
def page():
    resp = send_from_directory(HERE, 'index.html')
    resp.headers['Cache-Control'] = 'no-cache'
    return resp


@app.route('/api/whoami')
def whoami():
    return jsonify({'signed_in': authed(), 'user': USER})


@app.route('/api/login', methods=['POST'])
def login():
    now = time.time()
    if fails['until'] > now:
        return jsonify({'error': f'too many attempts, wait {int(fails["until"] - now)} s'}), 429
    pw = (request.get_json(silent=True) or {}).get('password') or ''
    if pw and pam.pam().authenticate(USER, pw, service='login'):
        fails['n'] = 0
        tok = secrets.token_urlsafe(32)
        sessions[tok] = now + SESSION_S
        resp = jsonify({'ok': True})
        resp.set_cookie('cw_session', tok, max_age=SESSION_S, httponly=True, samesite='Strict',
                        secure=request.headers.get('X-Forwarded-Proto') == 'https', path='/')
        return resp
    fails['n'] += 1
    if fails['n'] >= 5:
        fails['n'], fails['until'] = 0, now + 300
    return jsonify({'error': 'wrong password'}), 403


@app.route('/api/logout', methods=['POST'])
def logout():
    sessions.pop(request.cookies.get('cw_session') or '', None)
    resp = jsonify({'ok': True})
    resp.delete_cookie('cw_session', path='/')
    return resp


def running():
    return run['busy']


def summarize_tool(name, inp):
    inp = inp or {}
    if name in ('Read', 'Edit', 'Write'):
        return os.path.relpath(inp.get('file_path', ''), REPO)
    if name == 'Bash':
        return inp.get('command', '')[:300]
    if name in ('Grep', 'Glob'):
        return inp.get('pattern', '')
    return json.dumps(inp)[:200]


def runner(text):
    try:
        _runner(text)
    except Exception as e:  # noqa: BLE001
        add_event('error', text=f'panel error: {e}')
    finally:
        run['proc'] = None
        run['busy'] = False


def _runner(text):
    cmd = [CLAUDE, '-p', text, '--output-format', 'stream-json', '--verbose',
           '--permission-mode', 'acceptEdits',
           '--allowedTools', ','.join(ALLOWED_TOOLS),
           '--disallowedTools', ','.join(DISALLOWED_TOOLS),
           '--append-system-prompt', SYSTEM_NOTE]
    if state.get('session_id'):
        cmd += ['--resume', state['session_id']]
    env = dict(os.environ, PATH=os.path.expanduser('~/.local/bin') + ':/usr/local/bin:/usr/bin:/bin')
    try:
        proc = subprocess.Popen(cmd, cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, env=env, start_new_session=True)
    except OSError as e:
        add_event('error', text=f'could not start claude: {e}')
        return
    run['proc'] = proc
    errs = []
    threading.Thread(target=lambda: errs.extend(proc.stderr), daemon=True).start()
    for line in proc.stdout:
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        typ = ev.get('type')
        if typ == 'system' and ev.get('subtype') == 'init':
            with lock:
                state['session_id'] = ev.get('session_id')
        elif typ == 'assistant':
            for blk in (ev.get('message') or {}).get('content') or []:
                if blk.get('type') == 'text' and blk.get('text', '').strip():
                    add_event('assistant', text=blk['text'])
                elif blk.get('type') == 'tool_use':
                    add_event('tool', name=blk.get('name'), detail=summarize_tool(blk.get('name'), blk.get('input')))
        elif typ == 'user':
            for blk in (ev.get('message') or {}).get('content') or []:
                if isinstance(blk, dict) and blk.get('type') == 'tool_result' and blk.get('is_error'):
                    c = blk.get('content')
                    c = c if isinstance(c, str) else json.dumps(c)
                    add_event('tool_error', text=c[:500])
        elif typ == 'result':
            add_event('result', ok=not ev.get('is_error'), cost=ev.get('total_cost_usd'),
                      secs=round((ev.get('duration_ms') or 0) / 1000), turns=ev.get('num_turns'),
                      denials=len(ev.get('permission_denials') or []))
    proc.wait()
    if proc.returncode not in (0, None) and proc.returncode != -signal.SIGTERM:
        tail = ''.join(errs)[-600:].strip()
        add_event('error', text=f'claude exited with code {proc.returncode}' + (f': {tail}' if tail else ''))
    changed = git('diff', '--stat', state.get('checkpoint') or 'HEAD')
    untracked = git('ls-files', '--others', '--exclude-standard')
    add_event('done', changed=changed, untracked=untracked,
              backend=any(f.endswith('.py') for f in (git('diff', '--name-only', state.get('checkpoint') or 'HEAD') + '\n' + untracked).split()))


@app.route('/api/send', methods=['POST'])
def send():
    text = ((request.get_json(silent=True) or {}).get('text') or '').strip()
    if not text:
        return jsonify({'error': 'empty message'}), 400
    with lock:
        if run['busy']:
            return jsonify({'error': 'Claude is still working on the last request'}), 409
        run['busy'] = True
    try:   # checkpoint: commit whatever is there, so Undo can go back to exactly this
        git('add', '-A')
        if git('status', '--porcelain'):
            git('commit', '-q', '-m', 'Checkpoint before Claude panel request', check=True)
        state['checkpoint'] = git('rev-parse', 'HEAD', check=True)
    except Exception as e:  # noqa: BLE001
        run['busy'] = False
        return jsonify({'error': f'git checkpoint failed: {e}'}), 500
    add_event('user', text=text, checkpoint=state['checkpoint'][:8])
    run['started'] = time.time()
    t = threading.Thread(target=runner, args=(text,), daemon=True)
    t.start()
    time.sleep(0.3)
    return jsonify({'ok': True})


@app.route('/api/events')
def events():
    since = request.args.get('since', type=int, default=0)
    with lock:
        evs = [e for e in state['events'] if e['seq'] > since]
    return jsonify({'events': evs, 'running': running(), 'session': bool(state.get('session_id')),
                    'checkpoint': (state.get('checkpoint') or '')[:8]})


@app.route('/api/stop', methods=['POST'])
def stop():
    p = run['proc']
    if p is not None and p.poll() is None:
        os.killpg(p.pid, signal.SIGTERM)
        add_event('info', text='Stopped.')
    return jsonify({'ok': True})


@app.route('/api/new', methods=['POST'])
def new_conversation():
    if running():
        return jsonify({'error': 'stop the current request first'}), 409
    with lock:
        state['session_id'] = None
    add_event('info', text='New conversation (Claude no longer remembers the earlier messages).')
    return jsonify({'ok': True})


@app.route('/api/undo', methods=['POST'])
def undo():
    if running():
        return jsonify({'error': 'stop the current request first'}), 409
    cp = state.get('checkpoint')
    if not cp:
        return jsonify({'error': 'no checkpoint yet'}), 400
    changed = git('diff', '--name-only', cp) + '\n' + git('ls-files', '--others', '--exclude-standard')
    git('reset', '-q', '--hard', cp)
    git('clean', '-q', '-fd', '--exclude=claude_web/.venv')
    backend = any(f.endswith('.py') for f in changed.split())
    add_event('info', text=f'Undone: repo reset to checkpoint {cp[:8]}.'
              + (' Python files changed, so press Restart dashboard.' if backend else ''))
    return jsonify({'ok': True, 'backend': backend})


@app.route('/api/restart', methods=['POST'])
def restart_dashboard():
    r = subprocess.run(['python3', '-m', 'py_compile', 'dashboard_api.py', 'electrical_history.py'],
                       cwd=REPO, capture_output=True, text=True, timeout=60)
    if r.returncode:
        add_event('error', text='Not restarted: dashboard_api.py does not compile.\n' + r.stderr[-800:])
        return jsonify({'error': 'compile failed, not restarted'}), 400
    r = subprocess.run(['sudo', '-n', '/usr/bin/systemctl', 'restart', 'dashboard-api'],
                       capture_output=True, text=True, timeout=60)
    if r.returncode:
        add_event('error', text='Restart failed: ' + (r.stderr.strip() or 'sudo rule missing?'))
        return jsonify({'error': 'restart failed'}), 500
    add_event('info', text='Dashboard restarted.')
    return jsonify({'ok': True})


if __name__ == '__main__':
    app.run(host='127.0.0.1', port=5020, threaded=True)
