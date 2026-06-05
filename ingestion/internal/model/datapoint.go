package model

type DataPoint struct {
	MetricName  string
	Tags        map[string]string
	TimestampNs int64
	Value       float64
}
