package lokisdk

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// metricKind 标识 metric 记录在一次发送窗口内的聚合方式。
type metricKind uint8

// metricID 是 metric 记录在暂存区 map 中的唯一键。
type metricID struct {
	kind metricKind
	key  string
}

const (
	// metricNone 表示普通日志，不参与 metric 合并。
	metricNone metricKind = iota
	// metricSumInt64 表示同 key 的取值在发送窗口内累加。
	metricSumInt64
	// metricAvgInt64 表示同 key 的取值在发送窗口内取平均。
	metricAvgInt64
)

// metricLevelValue 是 metric 记录写入 level 标签的值。
const metricLevelValue = "metric"

// MetricWithSumInt64 上报一条整型求和指标。
//
// key 是指标名称，value 是指标取值。在一次发送窗口内，相同 key 的所有调用会
// 累加合并，发送时只发送最后合并出的一条，正文形如 {"key":"...","value":N}。
// 未设置默认客户端时丢弃。
func MetricWithSumInt64(key string, value int64) {
	enqueueMetric(metricSumInt64, key, value)
}

// MetricWithAVGInt64 上报一条整型平均值指标。
//
// key 是指标名称，value 是指标取值。在一次发送窗口内，相同 key 的所有调用会
// 累计合并，发送时只发送最后合并出的一条，正文中的 value 为所有取值的平均值。
// 未设置默认客户端时丢弃。
func MetricWithAVGInt64(key string, value int64) {
	enqueueMetric(metricAvgInt64, key, value)
}

// enqueueMetric 把一条 metric 记录写入暂存区；未设置默认客户端时丢弃。
func enqueueMetric(kind metricKind, key string, value int64) {
	defer recoverEmit()
	if defaultSender == nil {
		return
	}
	defaultSender.disp.enqueue(entry{
		time:        time.Now(),
		labels:      []Label{{Key: Level, Value: metricLevelValue}},
		metricKind:  kind,
		metricKey:   key,
		metricSum:   value,
		metricCount: 1,
	})
}

// metricLine 依据聚合方式把 key 与当前累计值编码成一行 JSON。
//
// sum 直接输出累加值；avg 输出 sum/count 的平均值，用浮点数保留小数部分。
// 该函数只在 take 把暂存区交给发送端时调用一次，不在每次上报时执行。
func metricLine(kind metricKind, key string, sum, count int64) string {
	var value any = sum
	if kind == metricAvgInt64 && count > 0 {
		value = float64(sum) / float64(count)
	}
	b, err := json.Marshal(map[string]any{
		"key":   key,
		"value": value,
	})
	if err != nil {
		return fmt.Sprintf("key=%s value=%s", key, strconv.FormatInt(sum, 10))
	}
	return string(b)
}
