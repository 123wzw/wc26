package parsers

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"strconv"
	"strings"
)

type Point struct {
	X         float64
	Y         float64
	Z         float64
	Intensity float64
}

type PointCloud struct {
	Points []Point
}

func DetectFormat(filename string) string {
	lower := strings.ToLower(filename)
	if strings.HasSuffix(lower, ".pcd") {
		return "pcd"
	}
	if strings.HasSuffix(lower, ".ply") {
		return "ply"
	}
	return ""
}

func ParsePCD(r io.Reader) (*PointCloud, error) {
	br := bufio.NewReaderSize(r, 1024*1024)

	fields := []string{}
	dataType := ""
	points := 0

	for {
		line, err := br.ReadString('\n')
		if err != nil && len(line) == 0 {
			return nil, fmt.Errorf("unexpected end of PCD header")
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		if strings.HasPrefix(line, "FIELDS") || strings.HasPrefix(line, "fields") {
			parts := strings.Fields(line)
			if len(parts) > 1 {
				fields = parts[1:]
			}
		} else if strings.HasPrefix(line, "POINTS") || strings.HasPrefix(line, "points") {
			parts := strings.Fields(line)
			if len(parts) > 1 {
				points, _ = strconv.Atoi(parts[1])
			}
		} else if strings.HasPrefix(line, "DATA") || strings.HasPrefix(line, "data") {
			parts := strings.Fields(line)
			if len(parts) > 1 {
				dataType = strings.ToLower(parts[1])
			}
			break
		}
	}

	fieldIndices := map[string]int{}
	for i, f := range fields {
		fieldIndices[f] = i
	}

	cloud := &PointCloud{}
	if points > 0 {
		cloud.Points = make([]Point, 0, points)
	}

	switch dataType {
	case "ascii":
		scanner := bufio.NewScanner(br)
		scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) < 3 {
				continue
			}
			var p Point
			if idx, ok := fieldIndices["x"]; ok && idx < len(parts) {
				p.X, _ = strconv.ParseFloat(parts[idx], 64)
			}
			if idx, ok := fieldIndices["y"]; ok && idx < len(parts) {
				p.Y, _ = strconv.ParseFloat(parts[idx], 64)
			}
			if idx, ok := fieldIndices["z"]; ok && idx < len(parts) {
				p.Z, _ = strconv.ParseFloat(parts[idx], 64)
			}
			if idx, ok := fieldIndices["intensity"]; ok && idx < len(parts) {
				p.Intensity, _ = strconv.ParseFloat(parts[idx], 64)
			}
			cloud.Points = append(cloud.Points, p)
		}

	case "binary":
		fieldCount := len(fields)
		row := make([]float32, fieldCount)
		for {
			err := binary.Read(br, binary.LittleEndian, &row)
			if err != nil {
				break
			}
			var p Point
			if idx, ok := fieldIndices["x"]; ok {
				p.X = float64(row[idx])
			}
			if idx, ok := fieldIndices["y"]; ok {
				p.Y = float64(row[idx])
			}
			if idx, ok := fieldIndices["z"]; ok {
				p.Z = float64(row[idx])
			}
			if idx, ok := fieldIndices["intensity"]; ok {
				p.Intensity = float64(row[idx])
			}
			cloud.Points = append(cloud.Points, p)
		}

	default:
		return nil, fmt.Errorf("unsupported PCD data type: %s", dataType)
	}

	if len(cloud.Points) == 0 {
		return nil, fmt.Errorf("no points found in PCD file")
	}

	return cloud, nil
}

func ParsePLY(r io.Reader) (*PointCloud, error) {
	br := bufio.NewReaderSize(r, 1024*1024)

	vertexCount := 0
	dataType := ""
	properties := []string{}

	for {
		line, err := br.ReadString('\n')
		if err != nil && len(line) == 0 {
			return nil, fmt.Errorf("unexpected end of PLY header")
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		if strings.HasPrefix(line, "format") {
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				dataType = strings.ToLower(parts[1])
			}
		} else if strings.HasPrefix(line, "element vertex") {
			parts := strings.Fields(line)
			if len(parts) >= 3 {
				vertexCount, _ = strconv.Atoi(parts[2])
			}
		} else if strings.HasPrefix(line, "property") {
			parts := strings.Fields(line)
			if len(parts) >= 3 {
				properties = append(properties, parts[2])
			}
		} else if line == "end_header" {
			break
		}
	}

	propIndices := map[string]int{}
	for i, p := range properties {
		propIndices[p] = i
	}

	cloud := &PointCloud{}
	if vertexCount > 0 {
		cloud.Points = make([]Point, 0, vertexCount)
	}

	switch dataType {
	case "ascii", "":
		scanner := bufio.NewScanner(br)
		scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) < 3 {
				continue
			}
			var p Point
			if idx, ok := propIndices["x"]; ok && idx < len(parts) {
				p.X, _ = strconv.ParseFloat(parts[idx], 64)
			}
			if idx, ok := propIndices["y"]; ok && idx < len(parts) {
				p.Y, _ = strconv.ParseFloat(parts[idx], 64)
			}
			if idx, ok := propIndices["z"]; ok && idx < len(parts) {
				p.Z, _ = strconv.ParseFloat(parts[idx], 64)
			}
			if idx, ok := propIndices["intensity"]; ok && idx < len(parts) {
				p.Intensity, _ = strconv.ParseFloat(parts[idx], 64)
			}
			if idx, ok := propIndices["red"]; ok && p.Intensity == 0 && idx < len(parts) {
				v, _ := strconv.ParseFloat(parts[idx], 64)
				p.Intensity = v / 255.0 * 100.0
			}
			cloud.Points = append(cloud.Points, p)
		}

	case "binary_little_endian":
		propCount := len(properties)
		row := make([]float32, propCount)
		for i := 0; i < vertexCount; i++ {
			err := binary.Read(br, binary.LittleEndian, &row)
			if err != nil {
				break
			}
			var p Point
			if idx, ok := propIndices["x"]; ok && idx < propCount {
				p.X = float64(row[idx])
			}
			if idx, ok := propIndices["y"]; ok && idx < propCount {
				p.Y = float64(row[idx])
			}
			if idx, ok := propIndices["z"]; ok && idx < propCount {
				p.Z = float64(row[idx])
			}
			if idx, ok := propIndices["intensity"]; ok && idx < propCount {
				p.Intensity = float64(row[idx])
			}
			cloud.Points = append(cloud.Points, p)
		}

	default:
		return nil, fmt.Errorf("unsupported PLY format: %s", dataType)
	}

	if len(cloud.Points) == 0 {
		return nil, fmt.Errorf("no points found in PLY file")
	}

	return cloud, nil
}
