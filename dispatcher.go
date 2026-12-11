package lokisdk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// entryOverhead 是单条 entry 在缓冲中的固定开销估算值（时间戳、级别、切片槽位等）。
const entryOverhead = 64

// ErrDispatchPanic 表示日志发送回调在发送过程中发生 panic，已被恢复为错误返回。
//
// 把 panic 收敛为错误是刻意设计：发送既可能发生在后台 goroutine，也可能发生在
// 业务调用链上，任何未恢复的 panic 都会终止进程或打断业务，与“日志不得影响业务”相背。
var ErrDispatchPanic = errors.New("loki: dispatch panic")

// recordPanic 把被恢复的 panic 写到 stderr，作为 Loki 不可用时的兜底可观测通道。
func recordPanic(r any) {
	fmt.Fprintf(os.Stderr, "lokisdk: recovered panic: %v\n", r)
}

// dispatcher 是日志发送的调度中心。
//
// 它不构造 HTTP 请求，只在内存中缓存 entry，并按以下任一条件触发一次 push：
// 条数达到 batchSize、体积达到 maxBatchBytes、或到达 flushInterval。
// 缓冲总量超过 maxBufferBytes 时，新的 entry 会被丢弃并计入 dropped。
type dispatcher struct {
	batchSize      int
	flushInterval  time.Duration
	maxBatchBytes  int64
	maxBufferBytes int64
	push           func(context.Context, []entry) error

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	buf      []entry
	metrics  map[metricID]entry
	bufBytes int64
	dropped  uint64
	// droppedByLevel 记录缓冲满被丢弃的日志条数，按 level 聚合。
	droppedByLevel map[string]uint64
	failed         uint64
	closed         bool

	notify   chan struct{}
	done     chan struct{}
	finished chan struct{}

	startOnce sync.Once
	closeOnce sync.Once
}

// newDispatcher 依据配置与 push 回调创建一个调度中心，但不会启动后台循环。
func newDispatcher(
	batchSize int,
	flushInterval time.Duration,
	maxBatchBytes, maxBufferBytes int64,
	push func(context.Context, []entry) error,
) *dispatcher {
	ctx, cancel := context.WithCancel(context.Background())
	return &dispatcher{
		batchSize:      batchSize,
		flushInterval:  flushInterval,
		maxBatchBytes:  maxBatchBytes,
		maxBufferBytes: maxBufferBytes,
		push:           push,
		ctx:            ctx,
		cancel:         cancel,
		droppedByLevel: make(map[string]uint64),
		notify:         make(chan struct{}, 1),
		done:           make(chan struct{}),
		finished:       make(chan struct{}),
	}
}

// start 启动后台发送循环；重复调用只生效一次。
func (d *dispatcher) start() {
	d.startOnce.Do(func() {
		go d.run()
	})
}

// run 是后台循环：在被唤醒、到点或收到停止信号时发送缓冲。
func (d *dispatcher) run() {
	defer close(d.finished)

	ticker := time.NewTicker(d.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-d.done:
			_ = d.send(d.ctx)
			return
		case <-ticker.C:
			_ = d.send(d.ctx)
		case <-d.notify:
			_ = d.send(d.ctx)
		}
	}
}

// enqueue 非阻塞地写入一条日志；缓冲已满或已关闭时丢弃并计入 dropped。
//
// 普通日志追加到 buf；metric 记录按 metricID 放入 metrics，重复上报直接在
// map 中累加，因此单次入队是 O(1)，不需要扫描暂存区。
// 因缓冲已满被丢弃的记录会按 level 聚合到 droppedByLevel，并在下一次
// take 时追加一条 logs_dropped 汇总日志，便于在 Loki 中观察丢失情况。
func (d *dispatcher) enqueue(e entry) {
	d.mu.Lock()
	if d.closed {
		d.dropped++
		d.mu.Unlock()
		return
	}

	var ready, dropped bool
	if e.metricKind != metricNone {
		ready, dropped = d.mergeMetric(e)
	} else {
		ready, dropped = d.appendLog(e)
	}
	d.mu.Unlock()

	// 达到发送阈值或发生丢弃时都尽快触发一次发送：
	// 前者正常发送，后者把丢弃汇总尽快带出去。
	if ready || dropped {
		d.signal()
	}
}

// appendLog 在持有 d.mu 时把普通日志追加到暂存区。
func (d *dispatcher) appendLog(e entry) (ready, dropped bool) {
	size := entrySize(e)
	if d.bufBytes+size > d.maxBufferBytes {
		d.recordDrop(e)
		return false, true
	}
	d.buf = append(d.buf, e)
	d.bufBytes += size
	return d.ready(), false
}

// mergeMetric 在持有 d.mu 时按 metricID 合并 metric 记录。
//
// 已存在同类记录则累加 metricSum 与 metricCount 并刷新时间戳，只保留一条；
// 不存在则首次放入 map。正文 line 留空，等到 take 时再统一编码。
func (d *dispatcher) mergeMetric(e entry) (ready, dropped bool) {
	id := metricID{kind: e.metricKind, key: e.metricKey}

	old, ok := d.metrics[id]
	if !ok {
		size := entrySize(e)
		if d.bufBytes+size > d.maxBufferBytes {
			d.recordDrop(e)
			return false, true
		}
		if d.metrics == nil {
			d.metrics = make(map[metricID]entry)
		}
		d.metrics[id] = e
		d.bufBytes += size
		return d.ready(), false
	}

	merged := old
	merged.metricSum += e.metricSum
	merged.metricCount += e.metricCount
	merged.time = e.time

	delta := entrySize(merged) - entrySize(old)
	if d.bufBytes+delta > d.maxBufferBytes {
		d.recordDrop(e)
		return false, true
	}
	d.metrics[id] = merged
	d.bufBytes += delta
	return d.ready(), false
}

// recordDrop 在持有 d.mu 时记录一次缓冲满丢弃，并按 level 聚合。
func (d *dispatcher) recordDrop(e entry) {
	d.dropped++
	if d.droppedByLevel == nil {
		d.droppedByLevel = make(map[string]uint64)
	}
	d.droppedByLevel[entryLevel(e)]++
}

// ready 在持有 d.mu 时判断是否达到发送阈值。
func (d *dispatcher) ready() bool {
	return len(d.buf)+len(d.metrics) >= d.batchSize || d.bufBytes >= d.maxBatchBytes
}

// send 取出当前缓冲并推送一次；失败时按条数计入 failed 并返回错误。
//
// push 过程中发生的 panic 会被恢复为 ErrDispatchPanic 并计入 failed，
// 以保证后台发送循环与业务调用方都不会被日志链路中的 panic 打断。
func (d *dispatcher) send(ctx context.Context) (err error) {
	var batch []entry
	defer func() {
		if r := recover(); r != nil {
			d.mu.Lock()
			d.failed += uint64(len(batch))
			d.mu.Unlock()
			recordPanic(r)
			err = fmt.Errorf("loki: send panic recovered: %v: %w", r, ErrDispatchPanic)
		}
	}()

	batch = d.take()
	if len(batch) == 0 {
		return nil
	}
	if pushErr := d.push(ctx, batch); pushErr != nil {
		d.mu.Lock()
		d.failed += uint64(len(batch))
		d.mu.Unlock()
		return pushErr
	}
	return nil
}

// close 停止后台循环并做最后一次发送；ctx 用于限定等待退出时间。
func (d *dispatcher) close(ctx context.Context) error {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		close(d.done)

		d.startOnce.Do(func() {
			_ = d.send(ctx)
			close(d.finished)
		})
	})

	select {
	case <-d.finished:
		d.cancel()
		return nil
	case <-ctx.Done():
		d.cancel()
		return fmt.Errorf("loki: close dispatcher: %w", ctx.Err())
	}
}

// take 取出当前暂存区并重置计数。
//
// 普通日志直接取 buf；存在 metric 时把 map 中已合并的记录整体追加到批次，
// 再用 clear 清空并复用底层桶，避免高频 flush 反复分配 map。
// 若存在因缓冲满被丢弃的记录，会额外追加一条 logs_dropped 汇总日志；
// metric 的 line 在释放锁后再统一编码，避免在锁内做 JSON 序列化。
func (d *dispatcher) take() []entry {
	d.mu.Lock()

	hasMetrics := len(d.metrics) > 0
	hasDrops := len(d.droppedByLevel) > 0
	if len(d.buf) == 0 && !hasMetrics && !hasDrops {
		d.mu.Unlock()
		return nil
	}

	var batch []entry
	if hasMetrics {
		batch = make([]entry, 0, len(d.buf)+len(d.metrics)+1)
		batch = append(batch, d.buf...)
		for _, e := range d.metrics {
			batch = append(batch, e)
		}
		clear(d.metrics)
	} else {
		batch = d.buf
	}
	d.buf = nil
	d.bufBytes = 0

	if hasDrops {
		batch = append(batch, d.dropSummaryLocked())
	}
	d.mu.Unlock()

	for i := range batch {
		if batch[i].metricKind != metricNone {
			batch[i].line = metricLine(batch[i].metricKind, batch[i].metricKey, batch[i].metricSum, batch[i].metricCount)
		}
	}
	return batch
}

// dropSummaryLocked 构造并重置一次丢弃事件汇总，调用方必须持有 d.mu。
func (d *dispatcher) dropSummaryLocked() entry {
	counts := make(map[string]uint64, len(d.droppedByLevel))
	var total uint64
	for level, n := range d.droppedByLevel {
		counts[level] = n
		total += n
	}
	d.droppedByLevel = make(map[string]uint64)

	now := time.Now()
	return entry{
		time:   now,
		labels: []Label{{Key: Level, Value: string(LevelWarn)}},
		line: formatLine("loki logs dropped", []Field{
			{Key: "event", Value: "logs_dropped"},
			{Key: "reason", Value: "buffer_full"},
			{Key: "dropped", Value: counts},
			{Key: "dropped_total", Value: total},
			{Key: "time", Value: now.UnixMilli()},
		}),
	}
}

// entryLevel 从 entry 的标签中取日志级别，缺失时返回 unknown。
func entryLevel(e entry) string {
	for _, l := range e.labels {
		if l.Key == Level && l.Value != "" {
			return l.Value
		}
	}
	return "unknown"
}

// signal 非阻塞地通知后台循环立即发送。
func (d *dispatcher) signal() {
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

// entrySize 估算一条 entry 的内存占用，用于内存上限控制。
func entrySize(e entry) int64 {
	size := int64(len(e.line)) + int64(len(e.metricKey)) + entryOverhead
	for _, l := range e.labels {
		size += int64(len(l.Key)) + int64(len(l.Value))
	}
	return size
}
