

from flask import Flask, request, render_template_string, Response, stream_with_context, jsonify
from datetime import datetime
import threading
import queue
import time
import json
import unittest

# --- Configuration ---
MAX_HISTORY = 100
KEEPALIVE_INTERVAL = 15  # seconds: send a comment line to keep connections alive

app = Flask(__name__)
app.config['SECRET_KEY'] = 'replace-this-with-a-secure-random-key'

# In-memory state
message_history = []  # list of dicts: {nick, text, ts}
subscribers = set()   # set of queue.Queue objects for SSE subscribers
state_lock = threading.Lock()

# --- HTML served to browser ---
INDEX_HTML = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>Browser Chat (Flask + SSE)</title>
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <style>
    body { font-family: Arial, sans-serif; margin: 0; padding: 0; display:flex; height:100vh; }
    .sidebar { width:260px; background:#222; color:#fff; padding:16px; box-sizing:border-box; }
    .main { flex:1; display:flex; flex-direction:column; }
    .messages { flex:1; overflow:auto; padding:16px; background:#f3f3f3; }
    .input { display:flex; padding:12px; border-top:1px solid #ddd; }
    .input input[type=text] { flex:1; padding:8px; font-size:16px; }
    .input button { padding:8px 12px; margin-left:8px; }
    .msg { margin-bottom:10px; }
    .meta { font-size:12px; color:#666; }
    .nick { font-weight:700; }
    label, h2 { margin:0 0 8px 0; }
    .small { font-size:13px; color:#ccc; }
  </style>
</head>
<body>
  <div class="sidebar">
    <h2>Python Chat (SSE)</h2>
    <p class="small">A simple browser chat served from a single Python file. Uses SSE (EventSource).</p>
    <form id="nickForm">
      <label for="nick">Your nickname</label><br>
      <input id="nick" type="text" placeholder="e.g. Nikku" />
      <div style="margin-top:8px;"><button id="joinBtn">Join Chat</button></div>
    </form>
    <hr />
    <p class="small">Connected: <span id="status">No</span></p>
    <p class="small">Active subscribers: <span id="usersCount">0</span></p>
  </div>
  <div class="main">
    <div class="messages" id="messages"></div>
    <div class="input">
      <input id="messageInput" type="text" placeholder="Type a message..." disabled />
      <button id="sendBtn" disabled>Send</button>
    </div>
  </div>

  <script>
    let nick = null;
    const messagesEl = document.getElementById('messages');
    const nickInput = document.getElementById('nick');
    const nickForm = document.getElementById('nickForm');
    const statusEl = document.getElementById('status');
    const usersCountEl = document.getElementById('usersCount');
    const messageInput = document.getElementById('messageInput');
    const sendBtn = document.getElementById('sendBtn');

    function appendMessage(m) {
      const div = document.createElement('div');
      div.className = 'msg';
      div.innerHTML = '<span class="meta">[' + m.ts + '] </span>' +
                      '<span class="nick">' + escapeHtml(m.nick) + '</span>: ' +
                      escapeHtml(m.text);
      messagesEl.appendChild(div);
      messagesEl.scrollTop = messagesEl.scrollHeight;
    }

    function escapeHtml(s) {
      if(!s) return '';
      return s.replaceAll('&', '&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
    }

    function enableChat() {
      messageInput.disabled = false;
      sendBtn.disabled = false;
      nickInput.disabled = true;
      document.getElementById('joinBtn').disabled = true;
    }

    nickForm.addEventListener('submit', function(e){
      e.preventDefault();
      const val = nickInput.value.trim();
      if(!val) { alert('Enter a nickname'); return; }
      nick = val;
      enableChat();
      startEventSource();
    });

    sendBtn.addEventListener('click', function(){
      const text = messageInput.value.trim();
      if(!text) return;
      fetch('/send', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ nick: nick, text: text })
      }).then(res => {
        if(!res.ok) console.error('Failed to send');
      });
      messageInput.value = '';
    });

    messageInput.addEventListener('keydown', function(e){ if(e.key === 'Enter'){ sendBtn.click(); } });

    let evtSource = null;
    function startEventSource(){
      if(evtSource) evtSource.close();
      evtSource = new EventSource('/stream');
      evtSource.onopen = function(){ statusEl.textContent = 'Yes'; };
      evtSource.onerror = function(){ statusEl.textContent = 'No'; };
      evtSource.onmessage = function(e){
        try {
          const m = JSON.parse(e.data);
          appendMessage(m);
        } catch(err){ console.error('Invalid message', e.data); }
      };
      // meta events
      evtSource.addEventListener('meta', function(e){
        try {
          const obj = JSON.parse(e.data);
          usersCountEl.textContent = obj.subscribers;
        } catch(e){}
      });
    }

  </script>
</body>
</html>
"""

# --- Helper functions for SSE and message distribution ---

def _current_ts():
    return datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

def _push_message(nick, text):
    msg = {'nick': nick or 'Anonymous', 'text': text or '', 'ts': _current_ts()}
    with state_lock:
        message_history.append(msg)
        if len(message_history) > MAX_HISTORY:
            # remove oldest
            message_history.pop(0)
        # push to all subscribers
        dead = []
        for q in list(subscribers):
            try:
                q.put_nowait(msg)
            except Exception:
                dead.append(q)
        # cleanup dead queues
        for q in dead:
            try:
                subscribers.discard(q)
            except Exception:
                pass
    return msg

# --- Flask routes ---

@app.route('/')
def index():
    return render_template_string(INDEX_HTML)

@app.route('/history')
def history():
    # returns JSON history (useful for tests or initial sync)
    with state_lock:
        return jsonify(list(message_history))

@app.route('/send', methods=['POST'])
def send_message():
    # Expects JSON: { nick: str, text: str }
    data = request.get_json(force=True, silent=True) or {}
    nick = (data.get('nick') or 'Anonymous')[:50]
    text = (data.get('text') or '')[:1000]
    msg = _push_message(nick, text)
    return jsonify(msg), 201

@app.route('/stream')
def stream():
    def gen(q):
        # On connect: first send the existing history as individual events
        try:
            with state_lock:
                hist = list(message_history)
            for m in hist:
                yield f"data: {json.dumps(m)}\n\n"
            # then stream new messages
            last_keepalive = time.time()
            while True:
                try:
                    # wait for a new message with timeout so we can send keepalive
                    m = q.get(timeout=KEEPALIVE_INTERVAL)
                    yield f"data: {json.dumps(m)}\n\n"
                except queue.Empty:
                    # send a comment line as keepalive
                    yield ': keepalive\n\n'
                # continue looping
        finally:
            # client disconnected; make sure to remove subscriber
            with state_lock:
                subscribers.discard(q)
                # broadcast updated subscriber count via meta event
                meta = json.dumps({'subscribers': len(subscribers)})
                for other in list(subscribers):
                    try:
                        other.put_nowait({'__meta__': meta})
                    except Exception:
                        pass

    # create a queue for this subscriber
    q = queue.Queue()
    with state_lock:
        subscribers.add(q)
        # send updated subscriber count as a meta event to all
        meta = json.dumps({'subscribers': len(subscribers)})
        for other in list(subscribers):
            try:
                other.put_nowait({'__meta__': meta})
            except Exception:
                pass

    # The response must be streamed with correct mimetype
    return Response(stream_with_context(gen(q)), mimetype='text/event-stream')

# --- Unit tests ---
class ChatAppTests(unittest.TestCase):
    def setUp(self):
        # create a fresh test client and clear state
        self.app = app.test_client()
        with state_lock:
            message_history.clear()
            # remove subscribers (there shouldn't be any in tests)
            subscribers.clear()

    def test_send_and_history(self):
        # send a message
        res = self.app.post('/send', json={'nick': 'tester', 'text': 'hello world'})
        self.assertEqual(res.status_code, 201)
        data = res.get_json()
        self.assertIsInstance(data, dict)
        self.assertEqual(data['nick'], 'tester')
        self.assertEqual(data['text'], 'hello world')

        # history should contain the message
        res2 = self.app.get('/history')
        self.assertEqual(res2.status_code, 200)
        hist = res2.get_json()
        self.assertIsInstance(hist, list)
        self.assertEqual(len(hist), 1)
        self.assertEqual(hist[0]['nick'], 'tester')

    def test_history_limit(self):
        # push more than MAX_HISTORY messages and ensure old are dropped
        for i in range(MAX_HISTORY + 10):
            res = self.app.post('/send', json={'nick': f'n{i}', 'text': f'm{i}'})
            self.assertEqual(res.status_code, 201)
        res = self.app.get('/history')
        hist = res.get_json()
        self.assertEqual(len(hist), MAX_HISTORY)
        # earliest should correspond to the last MAX_HISTORY messages
        self.assertEqual(hist[0]['nick'], f'n{10}')

# --- Run server or tests ---
if __name__ == '__main__':
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == 'test':
        # run tests
        unittest.main(argv=[sys.argv[0]])
    else:
        print('Starting SSE chat server on http://127.0.0.1:5000')
        # Use Flask's built-in server. For production, run behind a proper WSGI server.
        app.run(host='0.0.0.0', port=5000, threaded=True)
