package stream

import (
	"encoding/json"
	"math"
)

const window = 50

type Sample struct {
	Timestamp int64    `json:"timestamp"`
	CPU       *float64 `json:"cpu"`
	RPS       *float64 `json:"rps"`
}

func (s Sample) Valid() bool {
	return s.Timestamp > 0 && s.Timestamp <= 253402300799 &&
		s.CPU != nil && *s.CPU >= 0 && *s.CPU <= 100 &&
		s.RPS != nil && *s.RPS >= 0 && *s.RPS <= 1e12
}

type Signal struct {
	Value    float64  `json:"value"`
	Forecast float64  `json:"forecast"`
	Score    *float64 `json:"z_score"`
	Outlier  bool     `json:"outlier"`
}

type Report struct {
	Timestamp int64  `json:"timestamp"`
	Samples   int    `json:"samples"`
	CPU       Signal `json:"cpu"`
	RPS       Signal `json:"rps"`
	Anomaly   bool   `json:"anomaly"`
	HighLoad  bool   `json:"high_load"`
}

// Значения идут от нового к старому. Прогноз включает текущую точку,
// а для проверки отклонения нужны только предыдущие наблюдения.
func estimate(values []float64) Signal {
	s := Signal{Value: values[0]}
	n := min(len(values), window)
	for _, x := range values[:n] {
		s.Forecast += x
	}
	s.Forecast /= float64(n)
	if len(values) <= window {
		return s
	}
	var mean, sum float64
	for i, x := range values[1:] {
		d := x - mean
		mean += d / float64(i+1)
		sum += d * (x - mean)
	}
	delta := s.Value - mean
	if sum == 0 {
		s.Outlier = delta != 0
		return s
	}
	z := delta / math.Sqrt(sum/window)
	s.Score = &z
	s.Outlier = math.Abs(z) > 2
	return s
}

func analyze(rows []string, threshold float64) (Report, error) {
	var r Report
	var cpu, rps [window + 1]float64
	for i, row := range rows {
		var point [3]float64
		if err := json.Unmarshal([]byte(row), &point); err != nil {
			return r, err
		}
		if i == 0 {
			r.Timestamp = int64(point[0])
		}
		cpu[i], rps[i] = point[1], point[2]
	}
	r.Samples = min(len(rows), window)
	r.CPU = estimate(cpu[:len(rows)])
	r.RPS = estimate(rps[:len(rows)])
	r.Anomaly = r.CPU.Outlier || r.RPS.Outlier
	r.HighLoad = r.Samples == window && r.RPS.Forecast > threshold
	return r, nil
}
