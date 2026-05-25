package main

import (
	"bufio"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

//go:embed static/index.html
var indexHTML []byte

//go:embed static/viewer.html
var viewerHTML []byte

// ─────────────────────────────────────────────────────────────────────────────
// Domain models
// ─────────────────────────────────────────────────────────────────────────────

type Camera struct {
	ID           string `json:"id"`
	DeviceID     string `json:"device_id"`
	RoomID       string `json:"room_id"`
	Name         string `json:"name"`
	StreamPath   string `json:"stream_path"`
	Active       bool   `json:"active"`
	Viewers      int    `json:"viewers"`
	VideoAssetID string `json:"video_asset_id,omitempty"`
	VideoFile    string `json:"video_file,omitempty"`
	Transport    string `json:"transport,omitempty"`
}

type Device struct {
	ID      string   `json:"id"`
	RoomID  string   `json:"room_id"`
	Name    string   `json:"name"`
	Cameras []Camera `json:"cameras"`
}

type Room struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Devices []Device `json:"devices"`
}

// ─────────────────────────────────────────────────────────────────────────────
// In-memory store (pre-seeded)
// ─────────────────────────────────────────────────────────────────────────────

type store struct {
	mu      sync.RWMutex
	rooms   map[string]*Room
	devices map[string]*Device
	cameras map[string]*Camera
}

func seedStore() *store {
	s := &store{
		rooms:   make(map[string]*Room),
		devices: make(map[string]*Device),
		cameras: make(map[string]*Camera),
	}
	for _, r := range []*Room{
		{ID: "room1", Name: "Control Wing"},
		{ID: "room2", Name: "Auto Track"},
	} {
		s.rooms[r.ID] = r
	}
	for _, d := range []*Device{
		{ID: "dev1", RoomID: "room1", Name: "Replay Rack"},
		{ID: "dev2", RoomID: "room1", Name: "Stream Router"},
		{ID: "dev3", RoomID: "room2", Name: "Track Rig A"},
		{ID: "dev4", RoomID: "room2", Name: "Track Rig B"},
	} {
		s.devices[d.ID] = d
	}
	for _, c := range []*Camera{
		{ID: "cam1", DeviceID: "dev1", RoomID: "room1", Name: "Master Control", StreamPath: "camera1"},
		{ID: "cam2", DeviceID: "dev1", RoomID: "room1", Name: "Replay Desk", StreamPath: "camera2"},
		{ID: "cam3", DeviceID: "dev2", RoomID: "room1", Name: "Upload Intake", StreamPath: "camera3"},
		{ID: "cam4", DeviceID: "dev3", RoomID: "room2", Name: "Pit Lane", StreamPath: "camera4"},
		{ID: "cam5", DeviceID: "dev4", RoomID: "room2", Name: "Start / Finish", StreamPath: "camera5"},
		{ID: "cam6", DeviceID: "dev4", RoomID: "room2", Name: "Turn 1 Chase", StreamPath: "camera6"},
		{ID: "cam7", DeviceID: "dev3", RoomID: "room2", Name: "Overhead Follow", StreamPath: "camera7"},
		{ID: "cam8", DeviceID: "dev4", RoomID: "room2", Name: "Garage Exit", StreamPath: "camera8"},
	} {
		s.cameras[c.ID] = c
	}
	return s
}

// ─────────────────────────────────────────────────────────────────────────────
// HLS ingest store
// ─────────────────────────────────────────────────────────────────────────────

type hlsSegment struct {
	data   []byte
	stored time.Time
}

// hlsStream holds the latest playlist and all live segments for one stream.
type hlsStream struct {
	mu       sync.RWMutex
	playlist []byte
	segments map[string]*hlsSegment
	lastPush time.Time
}

func newHLSStream() *hlsStream {
	return &hlsStream{segments: make(map[string]*hlsSegment)}
}

// put stores a playlist (.m3u8) or a segment (.ts) and prunes expired segments.
func (h *hlsStream) put(filename string, data []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastPush = time.Now()
	if strings.HasSuffix(filename, ".m3u8") {
		// Keep a copy so mutations to data don't corrupt the stored slice.
		cp := make([]byte, len(data))
		copy(cp, data)
		h.playlist = cp
	} else {
		cp := make([]byte, len(data))
		copy(cp, data)
		h.segments[filename] = &hlsSegment{data: cp, stored: time.Now()}
	}
	// Prune segments that are older than 60 s (well past any playlist window).
	cutoff := time.Now().Add(-60 * time.Second)
	for k, seg := range h.segments {
		if seg.stored.Before(cutoff) {
			delete(h.segments, k)
		}
	}
}

// remove deletes a single segment (called when FFmpeg sends HTTP DELETE for old segments).
func (h *hlsStream) remove(filename string) {
	h.mu.Lock()
	delete(h.segments, filename)
	h.mu.Unlock()
}

// isActive reports whether a push was received within the last 15 seconds.
func (h *hlsStream) isActive() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return time.Since(h.lastPush) < 15*time.Second
}

type hlsStore struct {
	mu      sync.RWMutex
	streams map[string]*hlsStream
}

func newHLSStore() *hlsStore {
	return &hlsStore{streams: make(map[string]*hlsStream)}
}

func (hs *hlsStore) getOrCreate(id string) *hlsStream {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	if s, ok := hs.streams[id]; ok {
		return s
	}
	s := newHLSStream()
	hs.streams[id] = s
	return s
}

func (hs *hlsStore) get(id string) (*hlsStream, bool) {
	hs.mu.RLock()
	defer hs.mu.RUnlock()
	s, ok := hs.streams[id]
	return s, ok
}

// ─────────────────────────────────────────────────────────────────────────────
// Server
// ─────────────────────────────────────────────────────────────────────────────

type mtxPathState struct {
	Ready   bool
	Readers int
}

type server struct {
	db           *store
	cameraSimURL string
	mtxAPIURL    string
	mtxWHEPURL   string
	hls          *hlsStore
	viewers      *viewerTracker
	idleStop     time.Duration
	idleSince    map[string]time.Time
	idleMu       sync.Mutex
	mtxMu        sync.RWMutex
	mtxPaths     map[string]mtxPathState

	upgrader  websocket.Upgrader
	wsClients map[*websocket.Conn]bool
	wsMu      sync.Mutex
}

type libraryVideo struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	FileName   string    `json:"file_name"`
	SizeBytes  int64     `json:"size_bytes"`
	UploadedAt time.Time `json:"uploaded_at"`
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("response does not implement http.Hijacker")
	}
	return hj.Hijack()
}

func (w *statusWriter) Flush() {
	if fl, ok := w.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func newServer() *server {
	viewerTTL := time.Duration(envIntOr("VIEWER_TTL_SECONDS", 12)) * time.Second
	idleStop := time.Duration(envIntOr("IDLE_STOP_SECONDS", 20)) * time.Second
	return &server{
		db:           seedStore(),
		cameraSimURL: envOr("CAMERA_SIMULATOR_URL", "http://camera-simulator:8081"),
		mtxAPIURL:    strings.TrimRight(envOr("MEDIAMTX_API_URL", "http://mediamtx:9997"), "/"),
		mtxWHEPURL:   strings.TrimRight(envOr("MEDIAMTX_WHEP_URL", "http://mediamtx:8889"), "/"),
		hls:          newHLSStore(),
		viewers:      newViewerTracker(viewerTTL),
		idleStop:     idleStop,
		idleSince:    make(map[string]time.Time),
		mtxPaths:     make(map[string]mtxPathState),
		upgrader:     websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }},
		wsClients:    make(map[*websocket.Conn]bool),
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

// viewerTracker counts unique HLS clients per stream (playlist/segment GETs).
type viewerTracker struct {
	mu      sync.Mutex
	streams map[string]map[string]time.Time
	ttl     time.Duration
}

func newViewerTracker(ttl time.Duration) *viewerTracker {
	return &viewerTracker{
		streams: make(map[string]map[string]time.Time),
		ttl:     ttl,
	}
}

func (vt *viewerTracker) touch(streamPath, clientKey string) {
	vt.mu.Lock()
	defer vt.mu.Unlock()
	if vt.streams[streamPath] == nil {
		vt.streams[streamPath] = make(map[string]time.Time)
	}
	vt.streams[streamPath][clientKey] = time.Now()
}

func (vt *viewerTracker) count(streamPath string) int {
	vt.mu.Lock()
	defer vt.mu.Unlock()
	clients := vt.streams[streamPath]
	if len(clients) == 0 {
		return 0
	}
	cutoff := time.Now().Add(-vt.ttl)
	n := 0
	for key, seen := range clients {
		if seen.Before(cutoff) {
			delete(clients, key)
			continue
		}
		n++
	}
	if len(clients) == 0 {
		delete(vt.streams, streamPath)
	}
	return n
}

// ─────────────────────────────────────────────────────────────────────────────
// WebSocket broadcast
// ─────────────────────────────────────────────────────────────────────────────

func (s *server) broadcast(evtType string, data interface{}) {
	msg, _ := json.Marshal(map[string]interface{}{"type": evtType, "data": data})
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for c := range s.wsClients {
		_ = c.WriteMessage(websocket.TextMessage, msg)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Camera simulator — VideoFile sync + upload/clear/assign proxy
// ─────────────────────────────────────────────────────────────────────────────

type simCamInfo struct {
	ID           string `json:"id"`
	VideoAssetID string `json:"video_asset_id"`
	VideoFile    string `json:"video_file"`
	Transport    string `json:"transport"`
}

func (s *server) syncVideoFiles() {
	resp, err := http.Get(s.cameraSimURL + "/cameras")
	if err != nil {
		log.Printf("event=sync_video_files status=error err=%q", err)
		return
	}
	defer resp.Body.Close()
	var sims []simCamInfo
	if err := json.NewDecoder(resp.Body).Decode(&sims); err != nil {
		log.Printf("event=sync_video_files status=error err=%q", err)
		return
	}
	s.db.mu.Lock()
	var changed []Camera
	for _, sc := range sims {
		cam, ok := s.db.cameras[sc.ID]
		if ok && (cam.VideoFile != sc.VideoFile || cam.VideoAssetID != sc.VideoAssetID || cam.Transport != sc.Transport) {
			cam.VideoAssetID = sc.VideoAssetID
			cam.VideoFile = sc.VideoFile
			cam.Transport = sc.Transport
			changed = append(changed, *cam)
		}
	}
	s.db.mu.Unlock()
	for _, c := range changed {
		log.Printf("event=camera_sync status=ok camera=%s asset=%s file=%q", c.ID, c.VideoAssetID, c.VideoFile)
		s.broadcast("camera_updated", c)
	}
}

var noRedirectClient = &http.Client{
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func (s *server) proxyUpload(w http.ResponseWriter, r *http.Request, id string) {
	url := s.cameraSimURL + "/library"
	req, err := http.NewRequest("POST", url, r.Body)
	if err != nil {
		http.Error(w, "proxy error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		http.Error(w, "camera-simulator unreachable: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		http.Error(w, "camera-simulator rejected upload", resp.StatusCode)
		return
	}
	var payload map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		http.Error(w, "bad upload response", http.StatusBadGateway)
		return
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		s.syncVideoFiles()
	}()
	log.Printf("event=upload_proxy status=ok camera=%s", id)
	writeJSON(w, payload)
}

func (s *server) proxyClear(w http.ResponseWriter, r *http.Request, id string) {
	url := fmt.Sprintf("%s/cameras/%s/clear", s.cameraSimURL, id)
	resp, err := noRedirectClient.Do(mustPost(url))
	if err != nil {
		http.Error(w, "camera-simulator unreachable: "+err.Error(), http.StatusBadGateway)
		return
	}
	resp.Body.Close()
	go func() {
		time.Sleep(400 * time.Millisecond)
		s.syncVideoFiles()
	}()
	log.Printf("event=clear_proxy status=ok camera=%s", id)
	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *server) proxyAssign(w http.ResponseWriter, r *http.Request, id string) {
	url := fmt.Sprintf("%s/cameras/%s/assign", s.cameraSimURL, id)
	req, err := http.NewRequest("POST", url, r.Body)
	if err != nil {
		http.Error(w, "proxy error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		http.Error(w, "camera-simulator unreachable: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		http.Error(w, "camera-simulator rejected assign", resp.StatusCode)
		return
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		s.syncVideoFiles()
	}()
	log.Printf("event=assign_proxy status=ok camera=%s", id)
	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *server) handleLibrary(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		resp, err := http.Get(s.cameraSimURL + "/library")
		if err != nil {
			http.Error(w, "camera-simulator unreachable: "+err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		var library []libraryVideo
		if err := json.NewDecoder(resp.Body).Decode(&library); err != nil {
			http.Error(w, "bad library response", http.StatusBadGateway)
			return
		}
		log.Printf("event=library_list status=ok count=%d", len(library))
		writeJSON(w, library)
	case http.MethodPost:
		s.proxyUpload(w, r, "")
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *server) proxyTransport(w http.ResponseWriter, r *http.Request, id string) {
	url := fmt.Sprintf("%s/cameras/%s/transport", s.cameraSimURL, id)
	req, err := http.NewRequest("POST", url, r.Body)
	if err != nil {
		http.Error(w, "proxy error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		http.Error(w, "camera-simulator unreachable: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		http.Error(w, "camera-simulator rejected transport change", resp.StatusCode)
		return
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		s.syncVideoFiles()
	}()
	log.Printf("event=transport_proxy status=ok camera=%s", id)
	writeJSON(w, map[string]string{"status": "ok"})
}

func mustPost(url string) *http.Request {
	req, _ := http.NewRequest("POST", url, nil)
	return req
}

// ─────────────────────────────────────────────────────────────────────────────
// Camera simulator control
// ─────────────────────────────────────────────────────────────────────────────

func (s *server) controlCamera(id string, start bool) {
	action := "stop"
	if start {
		action = "start"
	}
	url := fmt.Sprintf("%s/cameras/%s/%s", s.cameraSimURL, id, action)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		log.Printf("event=camera_control status=error action=%s camera=%s err=%q", action, id, err)
		return
	}
	resp.Body.Close()
	log.Printf("event=camera_control status=ok action=%s camera=%s", action, id)
}

// ─────────────────────────────────────────────────────────────────────────────
// HLS ingest handler  (camera-simulator → api-service)
//
//   PUT    /ingest/{streamPath}/{filename}   receive playlist or segment
//   DELETE /ingest/{streamPath}/{filename}   drop an old segment
// ─────────────────────────────────────────────────────────────────────────────

func (s *server) handleIngest(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	// expect ["ingest", streamPath, filename]
	if len(parts) < 3 {
		http.NotFound(w, r)
		return
	}
	streamPath, filename := parts[1], parts[2]

	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read body: "+err.Error(), http.StatusInternalServerError)
			log.Printf("event=ingest status=error stream=%s file=%s err=%q", streamPath, filename, err)
			return
		}
		s.hls.getOrCreate(streamPath).put(filename, data)
		// Immediately reflect active state on the camera.
		s.setCameraActive(streamPath, true)
		log.Printf("event=ingest status=ok stream=%s file=%s bytes=%d", streamPath, filename, len(data))
		w.WriteHeader(http.StatusCreated)

	case http.MethodDelete:
		if st, ok := s.hls.get(streamPath); ok {
			st.remove(filename)
		}
		log.Printf("event=ingest_delete status=ok stream=%s file=%s", streamPath, filename)
		w.WriteHeader(http.StatusNoContent)

	default:
		http.Error(w, "PUT or DELETE required", http.StatusMethodNotAllowed)
	}
}

// setCameraActive updates the Active flag of the camera that owns streamPath and
// broadcasts a camera_updated event if the state changed.
func (s *server) setCameraActive(streamPath string, active bool) {
	s.db.mu.Lock()
	var changed *Camera
	for _, cam := range s.db.cameras {
		if cam.StreamPath == streamPath {
			if cam.Active != active {
				cam.Active = active
				c := *cam
				changed = &c
			}
			break
		}
	}
	s.db.mu.Unlock()
	if changed != nil {
		log.Printf("event=camera_state stream=%s active=%t", streamPath, active)
		s.broadcast("camera_updated", *changed)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// HLS serving handler  (api-service → browsers / frontends)
//
//   GET /hls/{streamPath}/index.m3u8   live HLS playlist
//   GET /hls/{streamPath}/{seg}.ts     MPEG-TS segment
// ─────────────────────────────────────────────────────────────────────────────

func (s *server) handleHLS(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "GET required", http.StatusMethodNotAllowed)
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	// expect ["hls", streamPath, filename]
	if len(parts) < 3 {
		http.NotFound(w, r)
		return
	}
	streamPath, filename := parts[1], parts[2]
	s.recordHLSViewer(r, streamPath)

	st, ok := s.hls.get(streamPath)
	if !ok {
		http.Error(w, "stream not found", http.StatusNotFound)
		return
	}

	switch {
	case strings.HasSuffix(filename, ".m3u8"):
		st.mu.RLock()
		playlist := st.playlist
		st.mu.RUnlock()
		if len(playlist) == 0 {
			http.Error(w, "stream not ready yet — no playlist received", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.Write(playlist)

	case strings.HasSuffix(filename, ".ts"):
		st.mu.RLock()
		seg, ok := st.segments[filename]
		var data []byte
		if ok {
			data = seg.data
		}
		st.mu.RUnlock()
		if !ok {
			http.Error(w, "segment not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "video/MP2T")
		w.Header().Set("Cache-Control", "public, max-age=30")
		w.Write(data)

	default:
		http.NotFound(w, r)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// GET /streams — list all HLS streams currently known to the store
// ─────────────────────────────────────────────────────────────────────────────

func (s *server) handleStreamsList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET required", http.StatusMethodNotAllowed)
		return
	}

	type streamInfo struct {
		StreamPath string    `json:"stream_path"`
		Active     bool      `json:"active"`
		HLSURL     string    `json:"hls_url"`
		LastPush   time.Time `json:"last_push"`
		Segments   int       `json:"segments"`
	}

	s.hls.mu.RLock()
	out := make([]streamInfo, 0, len(s.hls.streams))
	for id, st := range s.hls.streams {
		st.mu.RLock()
		info := streamInfo{
			StreamPath: id,
			Active:     time.Since(st.lastPush) < 15*time.Second,
			HLSURL:     "/hls/" + id + "/index.m3u8",
			LastPush:   st.lastPush,
			Segments:   len(st.segments),
		}
		st.mu.RUnlock()
		out = append(out, info)
	}
	s.hls.mu.RUnlock()

	writeJSON(w, out)
}

// ─────────────────────────────────────────────────────────────────────────────
// Background polling
// ─────────────────────────────────────────────────────────────────────────────

func (s *server) recordHLSViewer(r *http.Request, streamPath string) {
	clientKey := r.RemoteAddr
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		clientKey = strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	s.viewers.touch(streamPath, clientKey)
}

func (s *server) refreshMtxPaths() map[string]mtxPathState {
	s.mtxMu.Lock()
	defer s.mtxMu.Unlock()

	out := make(map[string]mtxPathState)
	resp, err := http.Get(s.mtxAPIURL + "/v3/paths/list")
	if err != nil {
		return out
	}
	defer resp.Body.Close()
	var payload struct {
		Items []struct {
			Name    string     `json:"name"`
			Ready   bool       `json:"ready"`
			Readers []struct{} `json:"readers"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return out
	}
	for _, item := range payload.Items {
		out[item.Name] = mtxPathState{Ready: item.Ready, Readers: len(item.Readers)}
	}
	s.mtxPaths = out
	return out
}

func (s *server) mtxPathsSnapshot() map[string]mtxPathState {
	s.mtxMu.RLock()
	defer s.mtxMu.RUnlock()
	cp := make(map[string]mtxPathState, len(s.mtxPaths))
	for k, v := range s.mtxPaths {
		cp[k] = v
	}
	return cp
}

func (s *server) startPolling() {
	// Check HLS store activity every 3 s and update camera Active flags.
	go func() {
		t := time.NewTicker(3 * time.Second)
		defer t.Stop()
		for range t.C {
			s.refreshMtxPaths()
			s.checkHLSActivity()
			s.syncViewersAndIdleStop()
		}
	}()
	// Sync VideoFile / Transport state from camera-simulator every 4 s.
	go func() {
		t := time.NewTicker(4 * time.Second)
		defer t.Stop()
		for range t.C {
			s.syncVideoFiles()
		}
	}()
}

// checkHLSActivity scans the HLS store and marks cameras active/inactive based
// on whether segments are being pushed in.
func (s *server) checkHLSActivity() {
	s.hls.mu.RLock()
	activity := make(map[string]bool, len(s.hls.streams))
	for id, st := range s.hls.streams {
		activity[id] = st.isActive()
	}
	s.hls.mu.RUnlock()
	mtx := s.mtxPathsSnapshot()

	s.db.mu.Lock()
	var changed []Camera
	for _, cam := range s.db.cameras {
		active := activity[cam.StreamPath] || mtx[cam.StreamPath].Ready
		if cam.Active != active {
			cam.Active = active
			changed = append(changed, *cam)
		}
	}
	s.db.mu.Unlock()

	for _, c := range changed {
		log.Printf("event=camera_state stream=%s active=%t", c.StreamPath, c.Active)
		s.broadcast("camera_updated", c)
	}
}

// syncViewersAndIdleStop updates per-camera viewer counts and stops encoders
// when a stream is live but nobody is consuming HLS for IDLE_STOP_SECONDS.
func (s *server) syncViewersAndIdleStop() {
	s.hls.mu.RLock()
	ingestActive := make(map[string]bool, len(s.hls.streams))
	for id, st := range s.hls.streams {
		ingestActive[id] = st.isActive()
	}
	s.hls.mu.RUnlock()
	mtx := s.mtxPathsSnapshot()

	s.db.mu.Lock()
	var viewerChanged []Camera
	var toStop []string
	for _, cam := range s.db.cameras {
		n := s.viewers.count(cam.StreamPath) + mtx[cam.StreamPath].Readers
		if cam.Viewers != n {
			cam.Viewers = n
			viewerChanged = append(viewerChanged, *cam)
		}
		streamLive := ingestActive[cam.StreamPath] || mtx[cam.StreamPath].Ready
		if !streamLive {
			continue
		}
		if n > 0 {
			s.idleMu.Lock()
			delete(s.idleSince, cam.ID)
			s.idleMu.Unlock()
			continue
		}
		s.idleMu.Lock()
		since, tracking := s.idleSince[cam.ID]
		if !tracking {
			s.idleSince[cam.ID] = time.Now()
			s.idleMu.Unlock()
			continue
		}
		if time.Since(since) >= s.idleStop {
			delete(s.idleSince, cam.ID)
			toStop = append(toStop, cam.ID)
		}
		s.idleMu.Unlock()
	}
	s.db.mu.Unlock()

	for _, c := range viewerChanged {
		s.broadcast("camera_updated", c)
	}
	for _, id := range toStop {
		log.Printf("event=idle_stream_alert status=stop camera=%s reason=no_listeners idle_stop_s=%d",
			id, int(s.idleStop.Seconds()))
		go s.controlCamera(id, false)
	}
}

// GET /config — playback endpoints for the browser UI
func (s *server) handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET required", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, map[string]interface{}{
		"playback":     "webrtc",
		"whep_prefix":  "/whep",
		"hls_prefix":   "/hls",
		"latency_hint": "WebRTC (WHEP) — низька затримка; HLS — запасний варіант",
	})
}

// POST /streams/{streamPath}/touch — heartbeat while a WebRTC tile is open
func (s *server) handleStreamsRouter(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.Trim(strings.TrimPrefix(r.URL.Path, "/streams"), "/")
	if trimmed == "" {
		s.handleStreamsList(w, r)
		return
	}
	if strings.HasSuffix(trimmed, "/touch") && r.Method == http.MethodPost {
		streamPath := strings.TrimSuffix(trimmed, "/touch")
		s.recordHLSViewer(r, streamPath)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	http.NotFound(w, r)
}

// Proxy WHEP signaling to MediaMTX (browser → api-service → mediamtx:8889).
func (s *server) handleWHEPProxy(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/whep/") {
		http.NotFound(w, r)
		return
	}
	suffix := strings.TrimPrefix(r.URL.Path, "/whep")
	target := s.mtxWHEPURL + suffix
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header = r.Header.Clone()
	req.ContentLength = r.ContentLength

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		http.Error(w, "mediamtx unreachable: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Location") {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	if loc := resp.Header.Get("Location"); loc != "" {
		if strings.HasPrefix(loc, s.mtxWHEPURL) {
			loc = "/whep" + strings.TrimPrefix(loc, s.mtxWHEPURL)
		}
		w.Header().Set("Location", loc)
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// ─────────────────────────────────────────────────────────────────────────────
// HTTP handlers
// ─────────────────────────────────────────────────────────────────────────────

// GET /rooms — full tree: rooms → devices → cameras
func (s *server) handleGetRooms(w http.ResponseWriter, r *http.Request) {
	s.db.mu.RLock()
	defer s.db.mu.RUnlock()

	var rooms []Room
	for _, rm := range s.db.rooms {
		row := Room{ID: rm.ID, Name: rm.Name}
		for _, dev := range s.db.devices {
			if dev.RoomID != rm.ID {
				continue
			}
			d := Device{ID: dev.ID, RoomID: dev.RoomID, Name: dev.Name}
			for _, cam := range s.db.cameras {
				if cam.DeviceID == dev.ID {
					d.Cameras = append(d.Cameras, *cam)
				}
			}
			row.Devices = append(row.Devices, d)
		}
		rooms = append(rooms, row)
	}
	writeJSON(w, rooms)
}

// GET /cameras — flat list of all cameras with current state
func (s *server) handleGetCameras(w http.ResponseWriter, r *http.Request) {
	s.db.mu.RLock()
	defer s.db.mu.RUnlock()
	var cameras []Camera
	for _, c := range s.db.cameras {
		cameras = append(cameras, *c)
	}
	writeJSON(w, cameras)
}

// handleCamAction dispatches /cameras/{id}/{action} requests.
func (s *server) handleCamAction(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 3 {
		http.NotFound(w, r)
		return
	}
	id, action := parts[1], parts[2]

	switch action {
	case "watch":
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		s.watchCamera(w, r, id)
	case "upload":
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		s.proxyUpload(w, r, id)
	case "assign":
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		s.proxyAssign(w, r, id)
	case "clear":
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		s.proxyClear(w, r, id)
	case "transport":
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		s.proxyTransport(w, r, id)
	default:
		http.NotFound(w, r)
	}
}

// POST /cameras/{id}/watch — viewer wants to watch; start camera on demand.
func (s *server) watchCamera(w http.ResponseWriter, r *http.Request, id string) {
	s.db.mu.RLock()
	cam, ok := s.db.cameras[id]
	s.db.mu.RUnlock()
	if !ok {
		http.Error(w, "camera not found", http.StatusNotFound)
		return
	}

	if !cam.Active {
		go s.controlCamera(id, true)
	}
	log.Printf("event=watch_request status=ok camera=%s active_before=%t", id, cam.Active)

	writeJSON(w, map[string]string{
		"stream_path": cam.StreamPath,
		"hls_url":     "/hls/" + cam.StreamPath + "/index.m3u8",
		"status":      "starting",
	})
}

// GET /ws — WebSocket; pushes camera state changes to the browser.
func (s *server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("event=ws_upgrade status=error err=%q", err)
		return
	}

	s.wsMu.Lock()
	s.wsClients[conn] = true
	count := len(s.wsClients)
	s.wsMu.Unlock()
	log.Printf("event=ws_connection status=open clients=%d remote=%q", count, r.RemoteAddr)

	s.db.mu.RLock()
	var cameras []Camera
	for _, c := range s.db.cameras {
		cameras = append(cameras, *c)
	}
	s.db.mu.RUnlock()

	init, _ := json.Marshal(map[string]interface{}{"type": "init", "data": cameras})
	_ = conn.WriteMessage(websocket.TextMessage, init)

	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}

	s.wsMu.Lock()
	delete(s.wsClients, conn)
	count = len(s.wsClients)
	s.wsMu.Unlock()
	conn.Close()
	log.Printf("event=ws_connection status=closed clients=%d remote=%q", count, r.RemoteAddr)
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		log.Printf("event=http service=api method=%s path=%q status=%d duration_ms=%d remote=%q",
			r.Method, r.URL.Path, sw.status, time.Since(start).Milliseconds(), r.RemoteAddr)
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// CORS middleware
// ─────────────────────────────────────────────────────────────────────────────

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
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
	srv := newServer()
	srv.startPolling()

	mux := http.NewServeMux()

	// Static pages
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	mux.HandleFunc("/viewer", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/viewer" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(viewerHTML)
	})

	// Camera management
	mux.HandleFunc("/rooms", srv.handleGetRooms)
	mux.HandleFunc("/cameras", srv.handleGetCameras)
	mux.HandleFunc("/cameras/", srv.handleCamAction)
	mux.HandleFunc("/library", srv.handleLibrary)

	// WebSocket
	mux.HandleFunc("/ws", srv.handleWS)

	// ── HLS streaming ──────────────────────────────────────────────────────
	// PUT  /ingest/{streamPath}/{filename}  ← camera-simulator pushes here
	// DEL  /ingest/{streamPath}/{filename}  ← camera-simulator removes old seg
	mux.HandleFunc("/ingest/", srv.handleIngest)

	// GET  /hls/{streamPath}/index.m3u8    ← browsers fetch playlist
	// GET  /hls/{streamPath}/{seg}.ts      ← browsers fetch segments
	mux.HandleFunc("/hls/", srv.handleHLS)

	// GET  /streams                        ← list all active HLS streams
	// POST /streams/{path}/touch           ← WebRTC viewer heartbeat
	mux.HandleFunc("/streams", srv.handleStreamsRouter)
	mux.HandleFunc("/streams/", srv.handleStreamsRouter)

	mux.HandleFunc("/config", srv.handleConfig)
	mux.HandleFunc("/whep/", srv.handleWHEPProxy)

	// Debug
	mux.HandleFunc("/debug", func(w http.ResponseWriter, r *http.Request) {
		srv.db.mu.RLock()
		cams := make([]Camera, 0, len(srv.db.cameras))
		for _, c := range srv.db.cameras {
			cams = append(cams, *c)
		}
		srv.db.mu.RUnlock()

		srv.hls.mu.RLock()
		type dbgStream struct {
			StreamPath string `json:"stream_path"`
			Active     bool   `json:"active"`
			Segments   int    `json:"segments"`
		}
		var hlsInfo []dbgStream
		for id, st := range srv.hls.streams {
			st.mu.RLock()
			hlsInfo = append(hlsInfo, dbgStream{
				StreamPath: id,
				Active:     time.Since(st.lastPush) < 15*time.Second,
				Segments:   len(st.segments),
			})
			st.mu.RUnlock()
		}
		srv.hls.mu.RUnlock()

		srv.wsMu.Lock()
		wsCount := len(srv.wsClients)
		srv.wsMu.Unlock()

		writeJSON(w, map[string]interface{}{
			"ws_clients":  wsCount,
			"cameras":     cams,
			"hls_streams": hlsInfo,
		})
	})

	log.Println("API service listening on :8080  →  open http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", requestLogger(cors(mux))))
}
