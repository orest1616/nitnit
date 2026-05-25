package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ─────────────────────────────────────────────────────────────────────────────
// Streamer — manages one active FFmpeg HLS push process
// ─────────────────────────────────────────────────────────────────────────────

type streamer struct {
	mu         sync.Mutex
	cmd        *exec.Cmd
	streamName string // e.g. "upload-stream"
	videoFile  string // original file name shown in UI
	videoPath  string // full path on disk
	active     bool
	startedAt  time.Time
	ingestURL  string // base URL of api-service, e.g. http://api-service:8080
	uploadDir  string
}

// start stops any running FFmpeg and launches a new HLS push for videoPath.
func (s *streamer) start(videoPath, streamName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Kill previous process if any.
	if s.cmd != nil {
		_ = s.cmd.Process.Kill()
		s.cmd = nil
		s.active = false
	}

	segURL := fmt.Sprintf("%s/ingest/%s/seg%%05d.ts", s.ingestURL, streamName)
	playlistURL := fmt.Sprintf("%s/ingest/%s/index.m3u8", s.ingestURL, streamName)

	// -stream_loop -1 loops the file endlessly so the stream never ends.
	// Audio track is always present (anullsrc) even for videos with no audio.
	cmd := exec.Command("ffmpeg",
		"-re", "-stream_loop", "-1",
		"-i", videoPath,
		"-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
		"-map", "0:v:0",
		"-map", "1:a:0",
		"-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
		"-pix_fmt", "yuv420p",
		"-b:v", "2500k", "-maxrate", "2500k", "-bufsize", "5000k",
		"-g", "50", "-keyint_min", "25",
		"-c:a", "aac", "-b:a", "64k",
		"-f", "hls",
		"-hls_time", "2",
		"-hls_list_size", "5",
		"-hls_flags", "delete_segments+append_list",
		"-hls_segment_filename", segURL,
		"-method", "PUT",
		playlistURL,
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("ffmpeg start: %w", err)
	}

	s.cmd = cmd
	s.streamName = streamName
	s.videoFile = filepath.Base(videoPath)
	s.videoPath = videoPath
	s.active = true
	s.startedAt = time.Now()

	log.Printf("event=stream_start stream=%s file=%q url=%s", streamName, videoPath, playlistURL)

	// Watch for unexpected exit and clear state.
	go func() {
		_ = cmd.Wait()
		s.mu.Lock()
		if s.cmd == cmd {
			s.cmd = nil
			s.active = false
			log.Printf("event=stream_exit stream=%s", streamName)
		}
		s.mu.Unlock()
	}()

	return nil
}

// stop kills the active FFmpeg process.
func (s *streamer) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd != nil {
		_ = s.cmd.Process.Kill()
		s.cmd = nil
		s.active = false
		log.Printf("event=stream_stop stream=%s reason=manual", s.streamName)
	}
}

type statusResponse struct {
	Active     bool      `json:"active"`
	StreamName string    `json:"stream_name,omitempty"`
	VideoFile  string    `json:"video_file,omitempty"`
	HLSURL     string    `json:"hls_url,omitempty"`
	StartedAt  time.Time `json:"started_at,omitempty"`
	RunningFor string    `json:"running_for,omitempty"`
}

func (s *streamer) status() statusResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return statusResponse{Active: false}
	}
	return statusResponse{
		Active:     true,
		StreamName: s.streamName,
		VideoFile:  s.videoFile,
		HLSURL:     "/hls/" + s.streamName + "/index.m3u8",
		StartedAt:  s.startedAt,
		RunningFor: time.Since(s.startedAt).Round(time.Second).String(),
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// HTTP handlers
// ─────────────────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	http.Error(w, msg, code)
	log.Printf("event=http_error status=%d msg=%q", code, msg)
}

// POST /upload — multipart form with field "video" and optional field "stream_name"
func handleUpload(s *streamer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeErr(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		// Limit to 4 GB.
		if err := r.ParseMultipartForm(4 << 30); err != nil {
			writeErr(w, http.StatusBadRequest, "bad multipart: "+err.Error())
			return
		}

		file, header, err := r.FormFile("video")
		if err != nil {
			writeErr(w, http.StatusBadRequest, "missing 'video' field: "+err.Error())
			return
		}
		defer file.Close()

		streamName := strings.TrimSpace(r.FormValue("stream_name"))
		if streamName == "" {
			streamName = "upload-stream"
		}
		// Sanitize: only alphanumeric, dash, underscore.
		streamName = sanitize(streamName)
		if streamName == "" {
			streamName = "upload-stream"
		}

		// Save uploaded file.
		safeName := sanitize(header.Filename)
		if safeName == "" {
			safeName = "video.mp4"
		}
		destPath := filepath.Join(s.uploadDir, fmt.Sprintf("%d_%s", time.Now().Unix(), safeName))
		dest, err := os.Create(destPath)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "cannot save file: "+err.Error())
			return
		}
		written, err := io.Copy(dest, file)
		dest.Close()
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "write error: "+err.Error())
			return
		}
		log.Printf("event=upload_ok file=%q bytes=%d dest=%q", header.Filename, written, destPath)

		// Launch FFmpeg.
		if err := s.start(destPath, streamName); err != nil {
			writeErr(w, http.StatusInternalServerError, "stream start failed: "+err.Error())
			return
		}

		writeJSON(w, map[string]interface{}{
			"status":      "streaming",
			"stream_name": streamName,
			"hls_url":     "/hls/" + streamName + "/index.m3u8",
			"video_file":  header.Filename,
			"bytes":       written,
		})
	}
}

// POST /stop — kills the active stream.
func handleStop(s *streamer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeErr(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		s.stop()
		writeJSON(w, map[string]string{"status": "stopped"})
	}
}

// GET /status — returns current stream state as JSON.
func handleStatus(s *streamer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeErr(w, http.StatusMethodNotAllowed, "GET required")
			return
		}
		writeJSON(w, s.status())
	}
}

// GET / — HTML control panel.
func handleIndex() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write([]byte(indexHTML))
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

func sanitize(s string) string {
	s = filepath.Base(strings.TrimSpace(s))
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9',
			r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}

func requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("event=http service=upload-streamer method=%s path=%q duration_ms=%d remote=%q",
			r.Method, r.URL.Path, time.Since(start).Milliseconds(), r.RemoteAddr)
	})
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// main
// ─────────────────────────────────────────────────────────────────────────────

func main() {
	ingestURL := os.Getenv("STREAM_INGEST_URL")
	if ingestURL == "" {
		ingestURL = "http://api-service:8080"
	}
	uploadDir := os.Getenv("UPLOAD_DIR")
	if uploadDir == "" {
		uploadDir = "/tmp/video-uploads"
	}
	if err := os.MkdirAll(uploadDir, 0755); err != nil {
		log.Fatalf("cannot create upload dir %s: %v", uploadDir, err)
	}

	s := &streamer{ingestURL: ingestURL, uploadDir: uploadDir}

	mux := http.NewServeMux()
	mux.HandleFunc("/", handleIndex())
	mux.HandleFunc("/upload", handleUpload(s))
	mux.HandleFunc("/stop", handleStop(s))
	mux.HandleFunc("/status", handleStatus(s))

	log.Printf("Upload-streamer listening on :8082  (ingest → %s)", ingestURL)
	log.Fatal(http.ListenAndServe(":8082", requestLogger(cors(mux))))
}

// ─────────────────────────────────────────────────────────────────────────────
// Embedded HTML UI
// ─────────────────────────────────────────────────────────────────────────────

const indexHTML = `<!DOCTYPE html>
<html lang="uk">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Upload Streamer</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{
  min-height:100vh;
  font-family:"Avenir Next","Segoe UI",sans-serif;
  background:linear-gradient(160deg,#0d1117 0%,#0d1a2b 100%);
  color:#eef3f8;
  padding:36px 28px;
}
.shell{max-width:720px;margin:0 auto}
h1{font-size:30px;margin-bottom:6px;color:#4fa3ff}
.subtitle{color:#6b7f95;font-size:14px;margin-bottom:32px}
.card{
  background:rgba(255,255,255,0.04);
  border:1px solid rgba(255,255,255,0.09);
  border-radius:20px;
  padding:28px;
  margin-bottom:20px;
}
.card h2{font-size:16px;color:#97a8bb;text-transform:uppercase;letter-spacing:.06em;margin-bottom:18px}
label{display:block;font-size:13px;color:#7a8fa5;margin-bottom:6px}
input[type=text], input[type=file]{
  width:100%;
  padding:12px 14px;
  border:1px solid rgba(255,255,255,0.1);
  border-radius:12px;
  background:rgba(255,255,255,0.06);
  color:#eef3f8;
  font-size:14px;
  margin-bottom:16px;
}
.row{display:flex;gap:12px;margin-top:4px}
button{
  flex:1;
  padding:13px;
  border:none;
  border-radius:12px;
  font-size:14px;
  font-weight:700;
  cursor:pointer;
  transition:opacity .15s;
}
button:disabled{opacity:.4;cursor:default}
.btn-primary{background:#4fa3ff;color:#07111d}
.btn-danger{background:#ff4f4f;color:#fff}
.btn-primary:hover:not(:disabled){opacity:.85}
.btn-danger:hover:not(:disabled){opacity:.85}
.status-box{
  padding:16px 18px;
  border-radius:12px;
  font-size:13px;
  line-height:1.7;
  background:rgba(0,0,0,0.25);
  border:1px solid rgba(255,255,255,0.07);
  word-break:break-all;
  min-height:60px;
}
.dot{
  display:inline-block;
  width:8px;height:8px;
  border-radius:50%;
  margin-right:6px;
  vertical-align:middle;
}
.dot-live{background:#4ade80;box-shadow:0 0 6px #4ade80}
.dot-off{background:#555}
.hls-link{color:#4fa3ff;text-decoration:none}
.hls-link:hover{text-decoration:underline}
progress{
  width:100%;
  height:8px;
  border-radius:4px;
  margin-top:10px;
  accent-color:#4fa3ff;
  display:none;
}
</style>
</head>
<body>
<div class="shell">
  <h1>Upload Streamer</h1>
  <p class="subtitle">Завантаж відео — сервіс почне транслювати його на api-service як HLS-потік.</p>

  <div class="card">
    <h2>Завантаження відео</h2>

    <label for="streamName">Назва потоку</label>
    <input type="text" id="streamName" value="upload-stream"
           placeholder="upload-stream">

    <label for="fileInput">Відеофайл (mp4, mkv, mov, avi…)</label>
    <input type="file" id="fileInput" accept="video/*">

    <progress id="progress"></progress>

    <div class="row">
      <button class="btn-primary" id="startBtn" onclick="startStream()">Почати трансляцію</button>
      <button class="btn-danger"  id="stopBtn"  onclick="stopStream()" disabled>Зупинити</button>
    </div>
  </div>

  <div class="card">
    <h2>Статус потоку</h2>
    <div class="status-box" id="statusBox">Завантажте відео щоб почати…</div>
  </div>
</div>

<script>
let pollInterval = null;

function setStatus(html){ document.getElementById('statusBox').innerHTML = html; }

async function startStream(){
  const file = document.getElementById('fileInput').files[0];
  if(!file){ setStatus('<span style="color:#f87">Оберіть файл.</span>'); return; }

  const streamName = document.getElementById('streamName').value.trim() || 'upload-stream';

  document.getElementById('startBtn').disabled = true;
  document.getElementById('stopBtn').disabled  = false;

  const prog = document.getElementById('progress');
  prog.style.display = 'block';
  prog.removeAttribute('value'); // indeterminate

  setStatus('Завантаження файлу…');

  const fd = new FormData();
  fd.append('video', file);
  fd.append('stream_name', streamName);

  const xhr = new XMLHttpRequest();
  xhr.open('POST', '/upload');

  xhr.upload.onprogress = e => {
    if(e.lengthComputable){
      prog.value = e.loaded / e.total;
    }
  };

  xhr.onload = () => {
    prog.style.display = 'none';
    if(xhr.status >= 200 && xhr.status < 300){
      const res = JSON.parse(xhr.responseText);
      setStatus(buildStatus(res.stream_name, res.hls_url, res.video_file));
      startPolling();
    } else {
      setStatus('<span style="color:#f87">Помилка: ' + xhr.responseText + '</span>');
      document.getElementById('startBtn').disabled = false;
      document.getElementById('stopBtn').disabled  = true;
    }
  };

  xhr.onerror = () => {
    prog.style.display = 'none';
    setStatus('<span style="color:#f87">Мережева помилка.</span>');
    document.getElementById('startBtn').disabled = false;
    document.getElementById('stopBtn').disabled  = true;
  };

  xhr.send(fd);
}

async function stopStream(){
  clearInterval(pollInterval);
  await fetch('/stop', { method: 'POST' });
  setStatus('<span class="dot dot-off"></span>Трансляцію зупинено.');
  document.getElementById('startBtn').disabled = false;
  document.getElementById('stopBtn').disabled  = true;
}

function buildStatus(name, hlsURL, file){
  const apiBase = location.protocol + '//' + location.hostname;
  const viewerURL = apiBase + ':8080/hls/' + name + '/index.m3u8';
  return '<span class="dot dot-live"></span><strong>LIVE</strong><br>' +
    'Потік: <code>' + name + '</code><br>' +
    'Файл: <code>' + file + '</code><br>' +
    'HLS URL: <a class="hls-link" href="' + viewerURL + '" target="_blank">' + viewerURL + '</a><br>' +
    '<small style="color:#4b6070">Відкрий /viewer на api-service щоб переглянути.</small>';
}

function startPolling(){
  clearInterval(pollInterval);
  pollInterval = setInterval(async () => {
    const res = await fetch('/status').then(r => r.json()).catch(() => null);
    if(!res) return;
    if(res.active){
      setStatus(buildStatus(res.stream_name, res.hls_url, res.video_file) +
        '<br><small style="color:#4b6070">Тривалість: ' + res.running_for + '</small>');
    } else {
      clearInterval(pollInterval);
      setStatus('<span class="dot dot-off"></span>Потік завершився.');
      document.getElementById('startBtn').disabled = false;
      document.getElementById('stopBtn').disabled  = true;
    }
  }, 5000);
}
</script>
</body>
</html>`
