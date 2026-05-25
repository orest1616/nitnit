package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// stream-tester measures HLS startup latency and reports idle streams (no listeners).

type latencyResult struct {
	CameraID       string `json:"camera_id"`
	StreamPath     string `json:"stream_path"`
	WatchMS        int64  `json:"watch_ms"`
	PlaylistMS     int64  `json:"playlist_ms"`
	FirstSegmentMS int64  `json:"first_segment_ms,omitempty"`
	TotalMS        int64  `json:"total_ms"`
	OK             bool   `json:"ok"`
	Error          string `json:"error,omitempty"`
}

type cameraRow struct {
	ID         string `json:"id"`
	StreamPath string `json:"stream_path"`
	Active     bool   `json:"active"`
	Viewers    int    `json:"viewers"`
}

type streamRow struct {
	StreamPath string `json:"stream_path"`
	Active     bool   `json:"active"`
}

type monitorAlert struct {
	StreamPath string    `json:"stream_path"`
	CameraID   string    `json:"camera_id,omitempty"`
	Viewers    int       `json:"viewers"`
	Message    string    `json:"message"`
	At         time.Time `json:"at"`
}

type tester struct {
	apiURL          string
	pollInterval    time.Duration
	playlistTimeout time.Duration
	lastAlerts      map[string]time.Time
	alertMu         sync.Mutex
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Second
		}
	}
	return fallback
}

func newTester() *tester {
	return &tester{
		apiURL:          strings.TrimRight(envOr("API_SERVICE_URL", "http://api-service:8080"), "/"),
		pollInterval:    envDuration("HLS_POLL_INTERVAL", 400*time.Millisecond),
		playlistTimeout: envDuration("PLAYLIST_TIMEOUT", 45*time.Second),
		lastAlerts:      make(map[string]time.Time),
	}
}

func (t *tester) getJSON(path string, dest interface{}) error {
	resp, err := http.Get(t.apiURL + path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("GET %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return json.NewDecoder(resp.Body).Decode(dest)
}

func (t *tester) measureLatency(cameraID string) latencyResult {
	out := latencyResult{CameraID: cameraID}
	start := time.Now()

	var cameras []cameraRow
	if err := t.getJSON("/cameras", &cameras); err != nil {
		out.Error = err.Error()
		return out
	}
	var cam *cameraRow
	for i := range cameras {
		if cameras[i].ID == cameraID {
			cam = &cameras[i]
			break
		}
	}
	if cam == nil {
		out.Error = "camera not found"
		return out
	}
	out.StreamPath = cam.StreamPath

	watchStart := time.Now()
	req, _ := http.NewRequest(http.MethodPost, t.apiURL+"/cameras/"+cameraID+"/watch", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		out.Error = "watch: " + err.Error()
		return out
	}
	resp.Body.Close()
	if resp.StatusCode >= 400 {
		out.Error = fmt.Sprintf("watch: HTTP %d", resp.StatusCode)
		return out
	}
	out.WatchMS = time.Since(watchStart).Milliseconds()

	playlistURL := t.apiURL + "/hls/" + cam.StreamPath + "/index.m3u8"
	deadline := time.Now().Add(t.playlistTimeout)
	var firstSegURL string

	for time.Now().Before(deadline) {
		seg, ready, err := t.fetchPlaylist(playlistURL)
		if err == nil && ready {
			out.PlaylistMS = time.Since(start).Milliseconds()
			firstSegURL = seg
			break
		}
		time.Sleep(t.pollInterval)
	}
	if out.PlaylistMS == 0 {
		out.Error = "playlist not ready within timeout"
		out.TotalMS = time.Since(start).Milliseconds()
		return out
	}

	if firstSegURL != "" {
		segStart := time.Now()
		for time.Now().Before(deadline) {
			r, err := http.Get(firstSegURL)
			if err == nil && r.StatusCode == 200 {
				_, _ = io.Copy(io.Discard, r.Body)
				r.Body.Close()
				out.FirstSegmentMS = time.Since(start).Milliseconds()
				_ = segStart
				break
			}
			if r != nil {
				r.Body.Close()
			}
			time.Sleep(t.pollInterval)
		}
	}

	out.TotalMS = time.Since(start).Milliseconds()
	out.OK = true
	return out
}

func (t *tester) fetchPlaylist(url string) (firstSeg string, ready bool, err error) {
	resp, err := http.Get(url)
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", false, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", false, err
	}
	base := url[:strings.LastIndex(url, "/")+1]
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasSuffix(line, ".ts") {
			if strings.HasPrefix(line, "http") {
				return line, true, nil
			}
			return base + line, true, nil
		}
	}
	return "", false, nil
}

func (t *tester) scanIdleStreams() []monitorAlert {
	var cameras []cameraRow
	if err := t.getJSON("/cameras", &cameras); err != nil {
		log.Printf("event=monitor status=error err=%q", err)
		return nil
	}
	var streams []streamRow
	if err := t.getJSON("/streams", &streams); err != nil {
		log.Printf("event=monitor status=error err=%q", err)
		return nil
	}

	activeStreams := make(map[string]bool, len(streams))
	for _, st := range streams {
		if st.Active {
			activeStreams[st.StreamPath] = true
		}
	}

	var alerts []monitorAlert
	now := time.Now()
	for _, cam := range cameras {
		if !activeStreams[cam.StreamPath] {
			continue
		}
		if cam.Viewers > 0 {
			continue
		}
		alerts = append(alerts, monitorAlert{
			StreamPath: cam.StreamPath,
			CameraID:   cam.ID,
			Viewers:    cam.Viewers,
			Message:    "потік активний, але слухачів немає — api-service зупинить трансляцію",
			At:         now,
		})
	}
	return alerts
}

func (t *tester) logAlerts(alerts []monitorAlert) {
	const dedupe = 30 * time.Second
	for _, a := range alerts {
		t.alertMu.Lock()
		last, seen := t.lastAlerts[a.StreamPath]
		if seen && time.Since(last) < dedupe {
			t.alertMu.Unlock()
			continue
		}
		t.lastAlerts[a.StreamPath] = time.Now()
		t.alertMu.Unlock()
		log.Printf("event=idle_stream_alert stream=%s camera=%s viewers=%d msg=%q",
			a.StreamPath, a.CameraID, a.Viewers, a.Message)
	}
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func main() {
	t := newTester()
	monitorEvery := envDuration("MONITOR_INTERVAL", 5*time.Second)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("/test/latency", func(w http.ResponseWriter, r *http.Request) {
		cameraID := r.URL.Query().Get("camera_id")
		if cameraID == "" && r.Method == http.MethodPost {
			var body struct {
				CameraID string `json:"camera_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			cameraID = body.CameraID
		}
		if cameraID == "" {
			cameraID = "cam1"
		}
		res := t.measureLatency(cameraID)
		status := http.StatusOK
		if !res.OK {
			status = http.StatusServiceUnavailable
		}
		log.Printf("event=latency_test camera=%s ok=%t watch_ms=%d playlist_ms=%d total_ms=%d err=%q",
			res.CameraID, res.OK, res.WatchMS, res.PlaylistMS, res.TotalMS, res.Error)
		writeJSON(w, status, res)
	})

	mux.HandleFunc("/monitor", func(w http.ResponseWriter, r *http.Request) {
		alerts := t.scanIdleStreams()
		t.logAlerts(alerts)
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"alerts": alerts,
			"count":  len(alerts),
		})
	})

	go func() {
		tick := time.NewTicker(monitorEvery)
		defer tick.Stop()
		for range tick.C {
			t.logAlerts(t.scanIdleStreams())
		}
	}()

	addr := ":8083"
	log.Printf("stream-tester listening on %s api=%s monitor_every=%s", addr, t.apiURL, monitorEvery)
	log.Fatal(http.ListenAndServe(addr, mux))
}
