package handlers

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"pcview/parsers"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type Server struct {
	UploadDir    string
	ThumbnailDir string
	Hub          *Hub
}

func NewServer() *Server {
	uploadDir := filepath.Join(os.TempDir(), "pcview-uploads")
	thumbDir := filepath.Join(os.TempDir(), "pcview-thumbnails")
	os.MkdirAll(uploadDir, 0755)
	os.MkdirAll(thumbDir, 0755)
	return &Server{
		UploadDir:    uploadDir,
		ThumbnailDir: thumbDir,
		Hub:          NewHub(),
	}
}

func randID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return fmt.Sprintf("%x", b)[:n]
}

func (s *Server) HandleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.WriteHeader(http.StatusOK)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 2<<30)

	reader, err := r.MultipartReader()
	if err != nil {
		http.Error(w, "failed to read multipart: "+err.Error(), http.StatusBadRequest)
		return
	}

	var filePath string
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			http.Error(w, "failed to read part: "+err.Error(), http.StatusBadRequest)
			return
		}

		if part.FormName() == "file" {
			fname := part.FileName()
			if fname == "" {
				http.Error(w, "no filename", http.StatusBadRequest)
				return
			}

			ext := strings.ToLower(filepath.Ext(fname))
			if ext != ".pcd" && ext != ".ply" {
				http.Error(w, "unsupported file format, only .pcd and .ply allowed", http.StatusBadRequest)
				return
			}

			tmpName := fmt.Sprintf("%d_%s", time.Now().UnixNano(), filepath.Base(fname))
			filePath = filepath.Join(s.UploadDir, tmpName)

			f, err := os.Create(filePath)
			if err != nil {
				http.Error(w, "failed to create file: "+err.Error(), http.StatusInternalServerError)
				return
			}
			defer f.Close()

			written, err := io.Copy(f, part)
			if err != nil {
				os.Remove(filePath)
				http.Error(w, "failed to write file: "+err.Error(), http.StatusInternalServerError)
				return
			}
			log.Printf("uploaded %s (%d bytes)", fname, written)
			break
		}
	}

	if filePath == "" {
		http.Error(w, "no file uploaded", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(map[string]string{
		"file":     filepath.Base(filePath),
		"filepath": filePath,
	})
}

func (s *Server) HandleStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
		return
	}

	filePath := r.URL.Query().Get("file")
	if filePath == "" {
		http.Error(w, "missing file parameter", http.StatusBadRequest)
		return
	}

	if !strings.HasPrefix(filePath, s.UploadDir) {
		http.Error(w, "invalid file path", http.StatusBadRequest)
		return
	}

	f, err := os.Open(filePath)
	if err != nil {
		http.Error(w, "file not found: "+err.Error(), http.StatusNotFound)
		return
	}
	defer f.Close()

	format := parsers.DetectFormat(filePath)
	var cloud *parsers.PointCloud

	switch format {
	case "pcd":
		cloud, err = parsers.ParsePCD(f)
	case "ply":
		cloud, err = parsers.ParsePLY(f)
	default:
		http.Error(w, "unsupported format", http.StatusBadRequest)
		return
	}

	if err != nil {
		http.Error(w, "parse error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	chunkSizeStr := r.URL.Query().Get("chunk")
	chunkSize := 50000
	if cs, err := strconv.Atoi(chunkSizeStr); err == nil && cs > 0 {
		chunkSize = cs
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	totalPoints := len(cloud.Points)

	var zmin, zmax, imin, imax float64
	zmin = math.Inf(1)
	zmax = math.Inf(-1)
	imin = math.Inf(1)
	imax = math.Inf(-1)
	for _, p := range cloud.Points {
		if p.Z < zmin {
			zmin = p.Z
		}
		if p.Z > zmax {
			zmax = p.Z
		}
		if p.Intensity < imin {
			imin = p.Intensity
		}
		if p.Intensity > imax {
			imax = p.Intensity
		}
	}

	metaData, _ := json.Marshal(map[string]interface{}{
		"type":    "meta",
		"total":   totalPoints,
		"format":  format,
		"zmin":    zmin,
		"zmax":    zmax,
		"imin":    imin,
		"imax":    imax,
		"stride":  4,
	})
	fmt.Fprintf(w, "data: %s\n\n", string(metaData))
	flusher.Flush()

	sent := 0
	for sent < totalPoints {
		end := sent + chunkSize
		if end > totalPoints {
			end = totalPoints
		}

		pointCount := end - sent
		binaryBuf := make([]byte, pointCount*4*4)
		for i := 0; i < pointCount; i++ {
			p := cloud.Points[sent+i]
			off := i * 16
			binary.LittleEndian.PutUint32(binaryBuf[off:off+4], math.Float32bits(float32(p.X)))
			binary.LittleEndian.PutUint32(binaryBuf[off+4:off+8], math.Float32bits(float32(p.Y)))
			binary.LittleEndian.PutUint32(binaryBuf[off+8:off+12], math.Float32bits(float32(p.Z)))
			binary.LittleEndian.PutUint32(binaryBuf[off+12:off+16], math.Float32bits(float32(p.Intensity)))
		}

		b64 := base64.StdEncoding.EncodeToString(binaryBuf)

		chunkData, _ := json.Marshal(map[string]interface{}{
			"type":  "chunk",
			"start": sent,
			"end":   end,
			"count": pointCount,
			"data":  b64,
		})

		fmt.Fprintf(w, "data: %s\n\n", string(chunkData))
		flusher.Flush()

		sent = end
	}

	doneData, _ := json.Marshal(map[string]interface{}{
		"type": "done",
	})
	fmt.Fprintf(w, "data: %s\n\n", string(doneData))
	flusher.Flush()
}

func (s *Server) HandleDownload(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
		return
	}

	var req struct {
		Points []float32 `json:"points"`
		Format string    `json:"format"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request: "+err.Error(), http.StatusBadRequest)
		return
	}

	if len(req.Points) == 0 {
		http.Error(w, "no points", http.StatusBadRequest)
		return
	}

	outFormat := req.Format
	if outFormat == "" {
		outFormat = "ply"
	}

	w.Header().Set("Content-Type", "application/octet-stream")

	switch outFormat {
	case "ply":
		w.Header().Set("Content-Disposition", "attachment; filename=export.ply")
		pointCount := len(req.Points) / 4
		fmt.Fprintf(w, "ply\n")
		fmt.Fprintf(w, "format ascii 1.0\n")
		fmt.Fprintf(w, "element vertex %d\n", pointCount)
		fmt.Fprintf(w, "property float x\n")
		fmt.Fprintf(w, "property float y\n")
		fmt.Fprintf(w, "property float z\n")
		fmt.Fprintf(w, "property float intensity\n")
		fmt.Fprintf(w, "end_header\n")
		for i := 0; i < pointCount; i++ {
			x := req.Points[i*4]
			y := req.Points[i*4+1]
			z := req.Points[i*4+2]
			intensity := req.Points[i*4+3]
			fmt.Fprintf(w, "%f %f %f %f\n", x, y, z, intensity)
		}

	case "pcd":
		w.Header().Set("Content-Disposition", "attachment; filename=export.pcd")
		pointCount := len(req.Points) / 4
		fmt.Fprintf(w, "# .PCD v0.7 - Point Cloud Data file format\n")
		fmt.Fprintf(w, "VERSION 0.7\n")
		fmt.Fprintf(w, "FIELDS x y z intensity\n")
		fmt.Fprintf(w, "SIZE 4 4 4 4\n")
		fmt.Fprintf(w, "TYPE F F F F\n")
		fmt.Fprintf(w, "COUNT 1 1 1 1\n")
		fmt.Fprintf(w, "WIDTH %d\n", pointCount)
		fmt.Fprintf(w, "HEIGHT 1\n")
		fmt.Fprintf(w, "VIEWPOINT 0 0 0 1 0 0 0\n")
		fmt.Fprintf(w, "POINTS %d\n", pointCount)
		fmt.Fprintf(w, "DATA ascii\n")
		for i := 0; i < pointCount; i++ {
			x := req.Points[i*4]
			y := req.Points[i*4+1]
			z := req.Points[i*4+2]
			intensity := req.Points[i*4+3]
			fmt.Fprintf(w, "%f %f %f %f\n", x, y, z, intensity)
		}

	default:
		http.Error(w, "unsupported export format", http.StatusBadRequest)
		return
	}
}

func (s *Server) HandleWS(w http.ResponseWriter, r *http.Request) {
	file := r.URL.Query().Get("file")
	username := r.URL.Query().Get("user")
	if username == "" {
		username = "Guest-" + randID(4)
	}
	if file == "" {
		http.Error(w, "missing file parameter", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws upgrade error: %v", err)
		return
	}

	clientID := randID(12)
	client := &Client{
		ID:       clientID,
		Username: username,
		RoomID:   file,
		Conn:     conn,
		Send:     make(chan []byte, 256),
		Hub:      s.Hub,
	}

	room := s.Hub.GetOrCreateRoom(file)
	room.AddClient(client)

	log.Printf("ws client joined: %s (%s) in room %s", clientID, username, file)

	go client.WritePump()
	client.ReadPump()
}

type Thumbnail struct {
	ID        string `json:"id"`
	File      string `json:"file"`
	Username  string `json:"username"`
	Note      string `json:"note,omitempty"`
	CreatedAt int64  `json:"createdAt"`
	URL       string `json:"url"`
}

func (s *Server) HandleThumbnailUpload(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
		return
	}

	file := r.URL.Query().Get("file")
	username := r.URL.Query().Get("user")
	note := r.URL.Query().Get("note")
	if file == "" {
		http.Error(w, "missing file parameter", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}

	var imgData []byte
	contentType := r.Header.Get("Content-Type")
	if strings.HasPrefix(contentType, "image/") {
		imgData = body
	} else {
		var req struct {
			Image string `json:"image"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		imgData, err = base64.StdEncoding.DecodeString(strings.TrimPrefix(req.Image, "data:image/png;base64,"))
		if err != nil {
			http.Error(w, "invalid base64 image", http.StatusBadRequest)
			return
		}
	}

	id := randID(10)
	ts := time.Now().Unix()
	filename := fmt.Sprintf("%s_%d_%s.png", file, ts, id)
	path := filepath.Join(s.ThumbnailDir, filename)

	if err := os.WriteFile(path, imgData, 0644); err != nil {
		http.Error(w, "failed to save thumbnail", http.StatusInternalServerError)
		return
	}

	meta := Thumbnail{
		ID:        id,
		File:      file,
		Username:  username,
		Note:      note,
		CreatedAt: ts * 1000,
		URL:       "/api/thumbnail/" + filename,
	}

	metaPath := path + ".json"
	metaBytes, _ := json.Marshal(meta)
	os.WriteFile(metaPath, metaBytes, 0644)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(meta)
}

func (s *Server) HandleThumbnailList(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	file := r.URL.Query().Get("file")

	files, err := os.ReadDir(s.ThumbnailDir)
	if err != nil {
		json.NewEncoder(w).Encode([]Thumbnail{})
		return
	}

	var list []Thumbnail
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".json") {
			continue
		}
		if file != "" && !strings.HasPrefix(f.Name(), file+"_") {
			continue
		}
		path := filepath.Join(s.ThumbnailDir, f.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var t Thumbnail
		if err := json.Unmarshal(data, &t); err != nil {
			continue
		}
		list = append(list, t)
	}

	sort.Slice(list, func(i, j int) bool {
		return list[i].CreatedAt > list[j].CreatedAt
	})

	if list == nil {
		list = []Thumbnail{}
	}

	json.NewEncoder(w).Encode(list)
}

func (s *Server) HandleThumbnailGet(w http.ResponseWriter, r *http.Request) {
	name := filepath.Base(r.URL.Path)
	if strings.Contains(name, "..") {
		http.Error(w, "invalid filename", http.StatusBadRequest)
		return
	}

	path := filepath.Join(s.ThumbnailDir, name)
	if _, err := os.Stat(path); os.IsNotExist(err) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	http.ServeFile(w, r, path)
}
