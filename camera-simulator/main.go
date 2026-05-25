package main

import (
	"bufio"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ─── Stats parsed from FFmpeg -progress output ────────────────────────────────

type stats struct {
	Frame   int64   `json:"frame"`
	FPS     float64 `json:"fps"`
	Bitrate string  `json:"bitrate"` // e.g. "623.4kbits/s"
	Time    string  `json:"time"`    // e.g. "00:01:23.04"
	SizeKB  int64   `json:"size_kb"`
	Speed   string  `json:"speed"` // e.g. "1.02x"
	mu      sync.Mutex
}

func (s *stats) snapshot() stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return stats{
		Frame: s.Frame, FPS: s.FPS, Bitrate: s.Bitrate,
		Time: s.Time, SizeKB: s.SizeKB, Speed: s.Speed,
	}
}

// parseProgress reads FFmpeg's "-progress pipe:1" key=value lines and updates st.
// Logs a summary every time FFmpeg emits a "progress=continue" line (~every 0.5 s).
func parseProgress(r io.Reader, id string, st *stats) {
	scanner := bufio.NewScanner(r)
	var frame int64
	var fps float64
	var bitrate, outTime, speed string
	var totalSize int64

	for scanner.Scan() {
		line := scanner.Text()
		kv := strings.SplitN(line, "=", 2)
		if len(kv) != 2 {
			continue
		}
		key, val := kv[0], kv[1]
		switch key {
		case "frame":
			frame, _ = strconv.ParseInt(val, 10, 64)
		case "fps":
			fps, _ = strconv.ParseFloat(val, 64)
		case "bitrate":
			bitrate = val
		case "out_time":
			outTime = strings.TrimSpace(val)
		case "total_size":
			n, _ := strconv.ParseInt(val, 10, 64)
			totalSize = n / 1024
		case "speed":
			speed = strings.TrimSpace(val)
		case "progress":
			st.mu.Lock()
			st.Frame = frame
			st.FPS = fps
			st.Bitrate = bitrate
			st.Time = outTime
			st.SizeKB = totalSize
			st.Speed = speed
			st.mu.Unlock()

			if val == "continue" {
				log.Printf("[cam %-4s] frame=%5d  fps=%4.1f  bitrate=%-16s  time=%s  sent=%5d KB  speed=%s",
					id, frame, fps, bitrate, outTime, totalSize, speed)
			}
		}
	}
}

// ─── Camera ───────────────────────────────────────────────────────────────────

type camera struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	StreamPath   string `json:"stream_path"`
	Active       bool   `json:"active"`
	VideoAssetID string `json:"video_asset_id,omitempty"`
	VideoFile    string `json:"video_file,omitempty"` // path to uploaded video (empty = use lavfi theme)
	Transport    string `json:"transport"`            // rtsp_transport: tcp | udp (default: tcp)
	wantRunning  bool
	cmd          *exec.Cmd
	st           *stats
}

type videoAsset struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	FileName   string    `json:"file_name"`
	SizeBytes  int64     `json:"size_bytes"`
	UploadedAt time.Time `json:"uploaded_at"`
	Path       string    `json:"-"`
}

type simulator struct {
	mu             sync.Mutex
	cameras        map[string]*camera
	library        map[string]*videoAsset
	ingestURL      string // api-service base URL for HLS push
	rtspPublishURL string // MediaMTX RTSP ingest, e.g. rtsp://mediamtx:8554
	uploadDir      string
}

type themeConfig struct {
	barColor string
	freq     int
	source   string // lavfi video source expression
	// encoding quality (empty = use defaults)
	bitrate string
	maxrate string
	bufsize string
	preset  string
	// geq per-pixel expressions for custom rendering (empty = skip)
	geqR string
	geqG string
	geqB string
}

func trackTheme(barColor string, freq int) themeConfig {
	return themeConfig{
		barColor: barColor,
		freq:     freq,
		source:   "color=c=black:s=1920x1080:r=30",
		bitrate:  "4000k",
		maxrate:  "4000k",
		bufsize:  "8000k",
		preset:   "medium",
		geqR:     "if(lt(hypot(X-895,Y-420),18)+lt(hypot(X-1025,Y-420),18)+lt(hypot(X-895,Y-660),18)+lt(hypot(X-1025,Y-660),18),20,if(between(X,910,1010)*(between(Y,415,460)+between(Y,625,665)),15,if(between(X,890,1030)*between(Y,400,680),195,if(between(X,740,762)+between(X,1158,1180),235,if(between(X,955,965)*lt(mod(Y+T*180,90),60),235,if(between(X,740,1180),102,55))))))",
		geqG:     "if(lt(hypot(X-895,Y-420),18)+lt(hypot(X-1025,Y-420),18)+lt(hypot(X-895,Y-660),18)+lt(hypot(X-1025,Y-660),18),20,if(between(X,910,1010)*(between(Y,415,460)+between(Y,625,665)),20,if(between(X,890,1030)*between(Y,400,680),25,if(between(X,740,762)+between(X,1158,1180),235,if(between(X,955,965)*lt(mod(Y+T*180,90),60),235,if(between(X,740,1180),102,130))))))",
		geqB:     "if(lt(hypot(X-895,Y-420),18)+lt(hypot(X-1025,Y-420),18)+lt(hypot(X-895,Y-660),18)+lt(hypot(X-1025,Y-660),18),20,if(between(X,910,1010)*(between(Y,415,460)+between(Y,625,665)),40,if(between(X,890,1030)*between(Y,400,680),25,if(between(X,740,762)+between(X,1158,1180),235,if(between(X,955,965)*lt(mod(Y+T*180,90),60),235,if(between(X,740,1180),102,40))))))",
	}
}

var themes = map[string]themeConfig{
	// cam1 — Mandelbrot fractal zoom
	"cam1": {barColor: "0x0d3b6e", freq: 330, source: "mandelbrot=size=1280x720:rate=25"},
	// cam2 — Conway's Game of Life (upscaled from 640×360)
	"cam2": {barColor: "0x5c0d6e", freq: 440, source: "life=s=640x360:rate=25:mold=10:ratio=0.2:death_color=#1a0033:life_color=#cc44ff,scale=1280:720"},
	// cam3 — Sierpinski triangle animation
	"cam3": {barColor: "0x0d6e2a", freq: 550, source: "sierpinski=size=1280x720:rate=25:jump=100:type=triangle"},
	// cam4 — Rule-110 cellular automaton (scrolling)
	"cam4": {barColor: "0x6e3d0d", freq: 660, source: "cellauto=s=1280x720:rate=25:rule=110:ratio=0.5:scroll=1"},
	// cam5..cam8 — multi-camera car broadcast test
	"cam5": trackTheme("0x1a1a1a", 220),
	"cam6": trackTheme("0x5d2f0f", 250),
	"cam7": trackTheme("0x0f4b5d", 280),
	"cam8": trackTheme("0x4b0f5d", 310),
}

func newSimulator() *simulator {
	ingestURL := os.Getenv("STREAM_INGEST_URL")
	if ingestURL == "" {
		ingestURL = "http://api-service:8080"
	}
	rtspURL := os.Getenv("RTSP_PUBLISH_URL")
	if rtspURL == "" {
		rtspURL = "rtsp://mediamtx:8554"
	}
	uploadDir := os.Getenv("UPLOAD_DIR")
	if uploadDir == "" {
		uploadDir = "/tmp/cam-uploads"
	}
	if err := os.MkdirAll(uploadDir, 0755); err != nil {
		log.Printf("warn: cannot create upload dir %s: %v", uploadDir, err)
	}
	sim := &simulator{
		ingestURL:      ingestURL,
		rtspPublishURL: strings.TrimRight(rtspURL, "/"),
		uploadDir:      uploadDir,
		library:        make(map[string]*videoAsset),
		cameras: map[string]*camera{
			"cam1": {ID: "cam1", Name: "Master Control", StreamPath: "camera1"},
			"cam2": {ID: "cam2", Name: "Replay Desk", StreamPath: "camera2"},
			"cam3": {ID: "cam3", Name: "Upload Intake", StreamPath: "camera3"},
			"cam4": {ID: "cam4", Name: "Pit Lane", StreamPath: "camera4"},
			"cam5": {ID: "cam5", Name: "Start / Finish", StreamPath: "camera5"},
			"cam6": {ID: "cam6", Name: "Turn 1 Chase", StreamPath: "camera6"},
			"cam7": {ID: "cam7", Name: "Overhead Follow", StreamPath: "camera7"},
			"cam8": {ID: "cam8", Name: "Garage Exit", StreamPath: "camera8"},
		},
	}
	sim.restoreLibrary()
	sim.bootstrapAutoNature("cam5", "auto_nature_2min__nature_waterfall")
	return sim
}

func (s *simulator) bootstrapAutoNature(cameraID, assetID string) {
	s.mu.Lock()
	asset, ok := s.library[assetID]
	if !ok {
		s.mu.Unlock()
		log.Printf("event=auto_nature status=skipped camera=%s asset=%s reason=%q", cameraID, assetID, "asset not found")
		return
	}
	cam, ok := s.cameras[cameraID]
	if !ok {
		s.mu.Unlock()
		log.Printf("event=auto_nature status=error camera=%s asset=%s reason=%q", cameraID, assetID, "camera not found")
		return
	}
	cam.VideoAssetID = asset.ID
	cam.VideoFile = asset.Name
	s.mu.Unlock()
	log.Printf("event=auto_nature status=assigned camera=%s asset=%s file=%q", cameraID, asset.ID, asset.Name)

	go func() {
		time.Sleep(1200 * time.Millisecond)
		if err := s.start(cameraID); err != nil {
			log.Printf("event=auto_nature status=error camera=%s asset=%s err=%q", cameraID, assetID, err)
			return
		}
		log.Printf("event=auto_nature status=started camera=%s asset=%s", cameraID, assetID)
	}()
}

func randomSuffix(n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	for i := range buf {
		buf[i] = alphabet[int(buf[i])%len(alphabet)]
	}
	return string(buf)
}

func sanitizeFileName(name string) string {
	name = filepath.Base(strings.TrimSpace(name))
	name = strings.ReplaceAll(name, " ", "_")
	name = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r
		case r >= 'A' && r <= 'Z':
			return r
		case r >= '0' && r <= '9':
			return r
		case r == '.' || r == '-' || r == '_':
			return r
		default:
			return '_'
		}
	}, name)
	if name == "" {
		return "video.bin"
	}
	return name
}

func parseStoredName(fileName string) string {
	parts := strings.SplitN(fileName, "__", 2)
	if len(parts) == 2 && parts[1] != "" {
		return parts[1]
	}
	return fileName
}

func (s *simulator) restoreLibrary() {
	entries, err := os.ReadDir(s.uploadDir)
	if err != nil {
		log.Printf("event=library_restore status=error dir=%q err=%q", s.uploadDir, err)
		return
	}
	restored := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			log.Printf("event=library_restore_entry status=error file=%q err=%q", entry.Name(), err)
			continue
		}
		id := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
		s.library[id] = &videoAsset{
			ID:         id,
			Name:       parseStoredName(entry.Name()),
			FileName:   entry.Name(),
			SizeBytes:  info.Size(),
			UploadedAt: info.ModTime(),
			Path:       filepath.Join(s.uploadDir, entry.Name()),
		}
		restored++
	}
	log.Printf("event=library_restore status=ok restored=%d dir=%q", restored, s.uploadDir)
}

// ─── Process management ───────────────────────────────────────────────────────

func (s *simulator) start(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cam, ok := s.cameras[id]
	if !ok {
		return fmt.Errorf("unknown camera: %s", id)
	}
	if cam.Active || cam.wantRunning {
		return nil
	}
	cam.wantRunning = true
	return s.launch(cam, id)
}

func (s *simulator) stop(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cam, ok := s.cameras[id]
	if !ok {
		return fmt.Errorf("unknown camera: %s", id)
	}
	cam.wantRunning = false
	if cam.cmd != nil {
		_ = cam.cmd.Process.Kill()
		cam.cmd = nil
		cam.Active = false
	}
	log.Printf("[cam %s] stopped", id)
	return nil
}

// assignVideo binds a library asset to a camera and restarts FFmpeg when needed.
// startStream forces wantRunning and launches even if the camera was idle.
func (s *simulator) assignVideo(id, assetID string, startStream bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	cam, ok := s.cameras[id]
	if !ok {
		return fmt.Errorf("unknown camera: %s", id)
	}
	asset, ok := s.library[assetID]
	if !ok {
		return fmt.Errorf("unknown library asset: %s", assetID)
	}
	cam.VideoAssetID = asset.ID
	cam.VideoFile = asset.Name
	wasRunning := cam.wantRunning
	if cam.cmd != nil {
		_ = cam.cmd.Process.Kill()
		cam.cmd = nil
		cam.Active = false
	}
	shouldStart := wasRunning || startStream
	if shouldStart {
		cam.wantRunning = true
		if err := s.launch(cam, id); err != nil {
			return err
		}
	}
	log.Printf("event=camera_assign status=ok camera=%s asset=%s file=%q restart=%t start_stream=%t",
		id, asset.ID, asset.Name, shouldStart, startStream)
	return nil
}

// setTransport updates the RTSP transport for a camera and restarts it if running.
func (s *simulator) setTransport(id, transport string) error {
	switch transport {
	case "tcp", "udp":
	default:
		return fmt.Errorf("unsupported transport %q (use tcp or udp)", transport)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cam, ok := s.cameras[id]
	if !ok {
		return fmt.Errorf("unknown camera: %s", id)
	}
	cam.Transport = transport
	wasRunning := cam.wantRunning
	if cam.cmd != nil {
		_ = cam.cmd.Process.Kill()
		cam.cmd = nil
		cam.Active = false
	}
	if wasRunning {
		return s.launch(cam, id)
	}
	log.Printf("event=transport_change status=ok camera=%s transport=%s", id, transport)
	return nil
}

// clearVideo removes the current library assignment from a camera and restarts it with its lavfi theme.
func (s *simulator) clearVideo(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	cam, ok := s.cameras[id]
	if !ok {
		return fmt.Errorf("unknown camera: %s", id)
	}
	oldAssetID := cam.VideoAssetID
	oldFile := cam.VideoFile
	cam.VideoAssetID = ""
	cam.VideoFile = ""
	wasRunning := cam.wantRunning
	if cam.cmd != nil {
		_ = cam.cmd.Process.Kill()
		cam.cmd = nil
		cam.Active = false
	}
	if wasRunning {
		if err := s.launch(cam, id); err != nil {
			return err
		}
	}
	log.Printf("event=camera_unassign status=ok camera=%s asset=%s file=%q restart=%t", id, oldAssetID, oldFile, wasRunning)
	return nil
}

// launch starts FFmpeg and a goroutine that parses its progress output.
// Must be called with s.mu held.
func (s *simulator) launch(cam *camera, id string) error {
	th := themes[id]

	// Build the video filter chain.
	// If the theme has geq expressions, prepend RGB pixel rendering before the overlay.
	overlayVF := fmt.Sprintf(
		"drawbox=x=0:y=ih-100:w=iw:h=100:color=%s@0.90:t=fill,"+
			"drawtext=text='%s':fontsize=46:fontcolor=white:"+
			"x=(w-text_w)/2:y=h-75,"+
			"drawtext=text='%%{localtime\\:%%T}':fontsize=30:"+
			"fontcolor=white:x=12:y=12,"+
			"drawtext=text='%s':fontsize=22:fontcolor=yellow@0.85:"+
			"x=12:y=52",
		th.barColor, cam.Name, id,
	)

	var vf string
	if th.geqR != "" {
		vf = fmt.Sprintf(
			"format=rgb24,geq=r='%s':g='%s':b='%s',format=yuv420p,%s",
			th.geqR, th.geqG, th.geqB, overlayVF,
		)
	} else {
		vf = overlayVF
	}

	// Encoding quality — use theme overrides or fall back to defaults.
	bitrate := "2500k"
	maxrate := "2500k"
	bufsize := "5000k"
	preset := "veryfast"
	if th.bitrate != "" {
		bitrate = th.bitrate
		maxrate = th.maxrate
		bufsize = th.bufsize
		preset = th.preset
	}

	// RTSP → MediaMTX (WebRTC/WHEP для фронта, низька затримка).
	// HLS PUT → api-service (роздача на інші сайти).
	segURL := fmt.Sprintf("%s/ingest/%s/seg%%05d.ts", s.ingestURL, cam.StreamPath)
	playlistURL := fmt.Sprintf("%s/ingest/%s/index.m3u8", s.ingestURL, cam.StreamPath)
	rtspURL := fmt.Sprintf("%s/%s", s.rtspPublishURL, cam.StreamPath)
	transport := cam.Transport
	if transport == "" {
		transport = "tcp"
	}

	muxOut := []string{
		"-g", "30", "-keyint_min", "15",
		"-f", "rtsp", "-rtsp_transport", transport, rtspURL,
		"-f", "hls",
		"-hls_time", "1",
		"-hls_list_size", "4",
		"-hls_flags", "delete_segments+append_list",
		"-hls_segment_filename", segURL,
		"-method", "PUT",
		playlistURL,
	}

	// Use a pipe so we can parse FFmpeg's structured progress output.
	pr, pw := io.Pipe()

	var cmd *exec.Cmd
	if cam.VideoAssetID != "" {
		assetID := cam.VideoAssetID
		asset, ok := s.library[assetID]
		if !ok {
			cam.VideoAssetID = ""
			cam.VideoFile = ""
			cam.wantRunning = false
			return fmt.Errorf("missing assigned asset %s for camera %s", assetID, id)
		}
		log.Printf("event=stream_source camera=%s source=library asset=%s file=%q", id, asset.ID, asset.Name)
		libraryVF := fmt.Sprintf(
			"scale=1920:1080:force_original_aspect_ratio=decrease,"+
				"pad=1920:1080:(ow-iw)/2:(oh-ih)/2:color=black,"+
				"drawtext=text='%s':fontsize=26:fontcolor=white@0.75:x=16:y=h-44",
			cam.Name,
		)
		args := []string{
			"-stream_loop", "-1",
			"-re",
			"-i", asset.Path,
			"-vf", libraryVF,
			"-c:v", "libx264", "-preset", preset, "-tune", "zerolatency",
			"-pix_fmt", "yuv420p",
			"-b:v", bitrate, "-maxrate", maxrate, "-bufsize", bufsize,
			"-c:a", "aac", "-b:a", "128k",
			"-progress", "pipe:1",
			"-stats_period", "2",
			"-nostats",
		}
		args = append(args, muxOut...)
		cmd = exec.Command("ffmpeg", args...)
	} else {
		// No uploaded video — use lavfi generative source.
		args := []string{
			"-re",
			"-f", "lavfi", "-i", th.source,
			"-f", "lavfi", "-i", fmt.Sprintf("sine=frequency=%d:sample_rate=44100", th.freq),
			"-vf", vf,
			"-c:v", "libx264", "-preset", preset, "-tune", "zerolatency",
			"-pix_fmt", "yuv420p",
			"-b:v", bitrate, "-maxrate", maxrate, "-bufsize", bufsize,
			"-c:a", "aac", "-b:a", "64k",
			"-progress", "pipe:1",
			"-stats_period", "2",
			"-nostats",
		}
		args = append(args, muxOut...)
		cmd = exec.Command("ffmpeg", args...)
	}
	cmd.Stdout = pw        // progress key=value pairs
	cmd.Stderr = os.Stderr // FFmpeg banner + errors

	if err := cmd.Start(); err != nil {
		_ = pw.Close()
		_ = pr.Close()
		cam.wantRunning = false
		return fmt.Errorf("ffmpeg start: %w", err)
	}

	st := &stats{}
	cam.cmd = cmd
	cam.Active = true
	cam.st = st

	// Parse progress in background
	go func() {
		parseProgress(pr, id, st)
	}()

	log.Printf("[cam %s] started rtsp=%s hls=%s", id, rtspURL, playlistURL)

	// Auto-retry on unexpected exit
	go func() {
		_ = cmd.Wait()
		_ = pw.Close()

		s.mu.Lock()
		isCurrent := cam.cmd == cmd
		if isCurrent {
			cam.cmd = nil
			cam.Active = false
			cam.st = nil
		}
		wantRetry := isCurrent && cam.wantRunning
		s.mu.Unlock()

		if !wantRetry {
			return
		}
		log.Printf("[cam %s] ffmpeg exited — retrying in 1 s", id)
		time.Sleep(1 * time.Second)

		s.mu.Lock()
		if cam.wantRunning && cam.cmd == nil {
			if err := s.launch(cam, id); err != nil {
				log.Printf("[cam %s] retry failed: %v", id, err)
			}
		}
		s.mu.Unlock()
	}()

	return nil
}

// ─── Status snapshot (safe for JSON / HTML) ───────────────────────────────────

type camSnapshot struct {
	ID           string  `json:"id"`
	Name         string  `json:"name"`
	StreamPath   string  `json:"stream_path"`
	Active       bool    `json:"active"`
	VideoAssetID string  `json:"video_asset_id,omitempty"`
	VideoFile    string  `json:"video_file,omitempty"`
	Frame        int64   `json:"frame"`
	FPS          float64 `json:"fps"`
	Bitrate      string  `json:"bitrate"`
	Time         string  `json:"time"`
	SizeKB       int64   `json:"size_kb"`
	Speed        string  `json:"speed"`
	Transport    string  `json:"transport"`
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		log.Printf("event=http service=camera-simulator method=%s path=%q status=%d duration_ms=%d remote=%q",
			r.Method, r.URL.Path, sw.status, time.Since(start).Milliseconds(), r.RemoteAddr)
	})
}

func (s *simulator) snapshot() []camSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]camSnapshot, 0, len(s.cameras))
	for _, c := range s.cameras {
		snap := camSnapshot{
			ID: c.ID, Name: c.Name,
			StreamPath: c.StreamPath, Active: c.Active,
			VideoAssetID: c.VideoAssetID,
			VideoFile:    c.VideoFile,
			Transport:    c.Transport,
		}
		if c.VideoAssetID == "" {
			snap.VideoFile = ""
		}
		if c.st != nil {
			st := c.st.snapshot()
			snap.Frame = st.Frame
			snap.FPS = st.FPS
			snap.Bitrate = st.Bitrate
			snap.Time = st.Time
			snap.SizeKB = st.SizeKB
			snap.Speed = st.Speed
		}
		out = append(out, snap)
	}
	return out
}

func (s *simulator) librarySnapshot() []videoAsset {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]videoAsset, 0, len(s.library))
	for _, asset := range s.library {
		out = append(out, videoAsset{
			ID:         asset.ID,
			Name:       asset.Name,
			FileName:   asset.FileName,
			SizeBytes:  asset.SizeBytes,
			UploadedAt: asset.UploadedAt,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].UploadedAt.After(out[j].UploadedAt)
	})
	return out
}

func (s *simulator) saveUpload(file io.Reader, header *multipart.FileHeader) (*videoAsset, error) {
	safeName := sanitizeFileName(header.Filename)
	id := fmt.Sprintf("%d_%s", time.Now().Unix(), randomSuffix(6))
	fileName := id + "__" + safeName
	destPath := filepath.Join(s.uploadDir, fileName)

	dest, err := os.Create(destPath)
	if err != nil {
		return nil, fmt.Errorf("cannot save file: %w", err)
	}
	defer dest.Close()

	written, err := io.Copy(dest, file)
	if err != nil {
		return nil, fmt.Errorf("write error: %w", err)
	}

	asset := &videoAsset{
		ID:         id,
		Name:       safeName,
		FileName:   fileName,
		SizeBytes:  written,
		UploadedAt: time.Now().UTC(),
		Path:       destPath,
	}

	s.mu.Lock()
	s.library[id] = asset
	s.mu.Unlock()

	log.Printf("event=library_upload status=ok asset=%s file=%q bytes=%d path=%q", asset.ID, asset.Name, written, destPath)
	return asset, nil
}

// ─── HTTP server ──────────────────────────────────────────────────────────────

func main() {
	sim := newSimulator()
	mux := http.NewServeMux()

	// GET / — live HTML dashboard
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		snaps := sim.snapshot()
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!DOCTYPE html><html><head><meta charset="UTF-8">
<meta http-equiv="refresh" content="3">
<title>Camera Simulator</title>
<style>
body{font-family:monospace;background:#0c0c12;color:#ccc;padding:24px}
h2{color:#4fc3f7;margin-bottom:4px}
p.sub{color:#555;font-size:12px;margin-bottom:20px}
table{border-collapse:collapse;width:100%;font-size:13px}
th{padding:6px 12px;text-align:left;color:#666;font-size:11px;text-transform:uppercase;border-bottom:1px solid #222}
td{padding:7px 12px;border-bottom:1px solid #1a1a28;vertical-align:middle}
.live{color:#4ade80}.off{color:#444}
.mono{color:#9ab}
.btn{background:#1e2a3a;border:1px solid #334;color:#8bc;padding:3px 8px;cursor:pointer;font-size:11px;border-radius:3px}
.btn:hover{background:#263545}
.btn-red{border-color:#533;color:#f66}
.btn-red:hover{background:#2a1515}
input[type=file]{font-size:11px;color:#777;max-width:160px}
.vfile{color:#4ade80;font-size:11px}
</style></head><body>
<h2>Camera Simulator :8081</h2>
<p class="sub">Auto-refreshes every 3 s &nbsp;|&nbsp;
<a href="/stats" style="color:#4fc3f7">JSON /stats</a></p>
<table>
<tr>
  <th>ID</th><th>Camera</th><th>Path</th><th>Status</th>
  <th>Frame</th><th>FPS</th><th>Bitrate</th><th>Sent</th><th>Duration</th><th>Speed</th>
  <th>Library source</th>
</tr>`)
		for _, c := range snaps {
			status := `<span class="off">● idle</span>`
			if c.Active {
				status = `<span class="live">● streaming</span>`
			}
			var uploadCell string
			if c.VideoFile != "" {
				uploadCell = fmt.Sprintf(
					`<span class="vfile">Assigned: ▶ %s</span>`,
					html.EscapeString(c.VideoFile),
				)
			} else {
				uploadCell = `<span class="mono">generator theme</span>`
			}
			fmt.Fprintf(w,
				`<tr><td>%s</td><td>%s</td><td class="mono">%s</td><td>%s</td>`+
					`<td class="mono">%d</td><td class="mono">%.1f</td><td class="mono">%s</td>`+
					`<td class="mono">%d KB</td><td class="mono">%s</td><td class="mono">%s</td>`+
					`<td>%s</td></tr>`,
				html.EscapeString(c.ID), html.EscapeString(c.Name),
				html.EscapeString(c.StreamPath), status,
				c.Frame, c.FPS, html.EscapeString(c.Bitrate),
				c.SizeKB, html.EscapeString(c.Time), html.EscapeString(c.Speed),
				uploadCell,
			)
		}
		fmt.Fprint(w, `</table>
<p style="margin-top:18px;color:#333;font-size:11px">
POST /cameras/{id}/start &nbsp;|&nbsp; POST /cameras/{id}/stop &nbsp;|&nbsp;
POST /library (field: video) &nbsp;|&nbsp; POST /cameras/{id}/assign &nbsp;|&nbsp; POST /cameras/{id}/clear &nbsp;|&nbsp;
GET /stats (JSON)
</p></body></html>`)
	})

	// GET /cameras or GET /stats — JSON snapshot
	jsonHandler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(sim.snapshot())
	}
	mux.HandleFunc("/cameras", jsonHandler)
	mux.HandleFunc("/stats", jsonHandler)
	mux.HandleFunc("/library", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(sim.librarySnapshot())
		case http.MethodPost:
			if parseErr := r.ParseMultipartForm(2 << 30); parseErr != nil {
				http.Error(w, "bad multipart: "+parseErr.Error(), http.StatusBadRequest)
				log.Printf("event=library_upload status=error err=%q", parseErr)
				return
			}
			file, header, formErr := r.FormFile("video")
			if formErr != nil {
				http.Error(w, "missing 'video' field: "+formErr.Error(), http.StatusBadRequest)
				log.Printf("event=library_upload status=error err=%q", formErr)
				return
			}
			defer file.Close()

			asset, err := sim.saveUpload(file, header)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				log.Printf("event=library_upload status=error file=%q err=%q", header.Filename, err)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"status": "ok",
				"asset":  asset,
			})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// POST /cameras/{id}/start|stop|clear|assign
	mux.HandleFunc("/cameras/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) != 3 {
			http.NotFound(w, r)
			return
		}
		id, action := parts[1], parts[2]
		var err error
		switch action {
		case "start":
			err = sim.start(id)
		case "stop":
			err = sim.stop(id)
		case "clear":
			err = sim.clearVideo(id)
		case "assign":
			var payload struct {
				VideoID     string `json:"video_id"`
				StartStream bool   `json:"start_stream"`
			}
			if decodeErr := json.NewDecoder(r.Body).Decode(&payload); decodeErr != nil {
				http.Error(w, "bad json: "+decodeErr.Error(), http.StatusBadRequest)
				log.Printf("event=camera_assign status=error camera=%s err=%q", id, decodeErr)
				return
			}
			if payload.VideoID == "" {
				http.Error(w, "missing video_id", http.StatusBadRequest)
				log.Printf("event=camera_assign status=error camera=%s err=%q", id, "missing video_id")
				return
			}
			err = sim.assignVideo(id, payload.VideoID, payload.StartStream)
		case "transport":
			var payload struct {
				Transport string `json:"transport"`
			}
			if decodeErr := json.NewDecoder(r.Body).Decode(&payload); decodeErr != nil {
				http.Error(w, "bad json: "+decodeErr.Error(), http.StatusBadRequest)
				log.Printf("event=transport_change status=error camera=%s err=%q", id, decodeErr)
				return
			}
			if payload.Transport == "" {
				http.Error(w, "missing transport", http.StatusBadRequest)
				return
			}
			err = sim.setTransport(id, payload.Transport)
		default:
			http.Error(w, "unknown action", http.StatusBadRequest)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			log.Printf("event=camera_action status=error camera=%s action=%s err=%q", id, action, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	log.Println("Camera simulator listening on :8081")
	log.Fatal(http.ListenAndServe(":8081", requestLogger(mux)))
}
