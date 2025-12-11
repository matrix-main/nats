package publisher

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
)

// StreamConfig 流配置
type StreamConfig struct {
	Name        string        `json:"name"`
	Subjects    []string      `json:"subjects"`
	Description string        `json:"description,omitempty"`
	MaxMsgs     int64         `json:"max_msgs,omitempty"`
	MaxBytes    int64         `json:"max_bytes,omitempty"`
	MaxAge      time.Duration `json:"max_age,omitempty"`
	Replicas    int           `json:"replicas,omitempty"`
}

// Config 发布器配置
type Config struct {
	NATSURL       string         `json:"nats_url"`
	Streams       []StreamConfig `json:"streams"`
	MaxReconnects int            `json:"max_reconnects"`
	ReconnectWait time.Duration  `json:"reconnect_wait"`
	Timeout       time.Duration  `json:"timeout"`
}

// Message 消息结构
type Message struct {
	Subject string            `json:"subject"`
	Data    []byte            `json:"data"`
	Headers map[string]string `json:"headers,omitempty"`
}

// PublishResult 发布结果
type PublishResult struct {
	Subject   string    `json:"subject"`
	Sequence  uint64    `json:"sequence"`
	Timestamp time.Time `json:"timestamp"`
	Error     error     `json:"error,omitempty"`
}

// Publisher JetStream发布器
type Publisher struct {
	config  Config
	nc      *nats.Conn
	js      nats.JetStreamContext
	mu      sync.RWMutex
	ctx     context.Context
	cancel  context.CancelFunc
	streams map[string]*nats.StreamInfo
	logger  *zap.Logger
}

// NewPublisher 创建新的发布器
func NewPublisher(config Config) (*Publisher, error) {
	if config.NATSURL == "" {
		config.NATSURL = nats.DefaultURL
	}
	if config.MaxReconnects == 0 {
		config.MaxReconnects = -1 // 无限重连
	}
	if config.ReconnectWait == 0 {
		config.ReconnectWait = 2 * time.Second
	}
	if config.Timeout == 0 {
		config.Timeout = 10 * time.Second
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Publisher{
		config:  config,
		ctx:     ctx,
		cancel:  cancel,
		streams: make(map[string]*nats.StreamInfo),
		logger:  zap.NewNop(), // 默认使用空日志器
	}, nil
}

// SetLogger 设置日志器
func (p *Publisher) SetLogger(logger *zap.Logger) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.logger = logger
}

// Connect 连接到NATS服务器
func (p *Publisher) Connect() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.nc != nil && p.nc.IsConnected() {
		return nil
	}

	nc, err := nats.Connect(
		p.config.NATSURL,
		nats.MaxReconnects(p.config.MaxReconnects),
		nats.ReconnectWait(p.config.ReconnectWait),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			p.logger.Error("NATS连接断开", zap.Error(err))
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			p.logger.Info("NATS重新连接成功", zap.String("url", nc.ConnectedUrl()))
		}),
	)
	if err != nil {
		return fmt.Errorf("连接NATS失败: %w", err)
	}

	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return fmt.Errorf("创建JetStream上下文失败: %w", err)
	}

	p.nc = nc
	p.js = js

	p.logger.Info("成功连接到NATS", zap.String("url", nc.ConnectedUrl()))
	return nil
}

// EnsureStreams 确保所有流存在
func (p *Publisher) EnsureStreams() error {
	if err := p.Connect(); err != nil {
		return err
	}

	for _, streamConfig := range p.config.Streams {
		if err := p.ensureStream(streamConfig); err != nil {
			return fmt.Errorf("创建流 %s 失败: %w", streamConfig.Name, err)
		}
	}

	return nil
}

// ensureStream 确保单个流存在
func (p *Publisher) ensureStream(config StreamConfig) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// 检查流是否已存在
	info, err := p.js.StreamInfo(config.Name)
	if err == nil {
		// 流已存在，检查是否需要更新配置
		needUpdate := false

		// 检查subjects是否有变化
		existingSubjects := make(map[string]bool)
		for _, subject := range info.Config.Subjects {
			existingSubjects[subject] = true
		}

		for _, subject := range config.Subjects {
			if !existingSubjects[subject] {
				needUpdate = true
				break
			}
		}

		if needUpdate {
			p.logger.Info("检测到流的配置变化，正在更新", zap.String("stream", config.Name))
			// 继续执行更新流配置的逻辑
		} else {
			p.streams[config.Name] = info
			p.logger.Info("流已存在且配置无变化", zap.String("stream", config.Name))
			return nil
		}
	}

	// 创建流配置
	streamCfg := &nats.StreamConfig{
		Name:        config.Name,
		Subjects:    config.Subjects,
		Description: config.Description,
		// 默认存储策略：文件存储，保留7天
		Storage: nats.FileStorage,
		MaxAge:  7 * 24 * time.Hour, // 7天
	}

	// 设置可选参数（会覆盖默认值）
	if config.MaxMsgs > 0 {
		streamCfg.MaxMsgs = config.MaxMsgs
	}
	if config.MaxBytes > 0 {
		streamCfg.MaxBytes = config.MaxBytes
	}
	if config.MaxAge > 0 {
		streamCfg.MaxAge = config.MaxAge
	}
	if config.Replicas > 0 {
		streamCfg.Replicas = config.Replicas
	}

	// 创建或更新流
	if info != nil {
		// 流已存在，需要更新
		info, err = p.js.UpdateStream(streamCfg)
		if err != nil {
			return fmt.Errorf("更新流失败: %w", err)
		}
		p.streams[config.Name] = info
		p.logger.Info("成功更新流", zap.String("stream", config.Name))
	} else {
		// 流不存在，创建新流
		info, err = p.js.AddStream(streamCfg)
		if err != nil {
			return fmt.Errorf("创建流失败: %w", err)
		}
		p.streams[config.Name] = info
		p.logger.Info("成功创建流", zap.String("stream", config.Name))
	}
	return nil
}

// Publish 发布单条消息
func (p *Publisher) Publish(subject string, data interface{}) (*PublishResult, error) {
	if err := p.Connect(); err != nil {
		return nil, err
	}

	// 序列化数据
	var payload []byte
	var err error

	switch v := data.(type) {
	case []byte:
		payload = v
	case string:
		payload = []byte(v)
	default:
		payload, err = json.Marshal(data)
		if err != nil {
			return nil, fmt.Errorf("序列化数据失败: %w", err)
		}
	}

	// 发布消息
	ctx, cancel := context.WithTimeout(p.ctx, p.config.Timeout)
	defer cancel()

	ack, err := p.js.PublishAsync(subject, payload)
	if err != nil {
		return &PublishResult{
			Subject: subject,
			Error:   fmt.Errorf("发布消息失败: %w", err),
		}, err
	}

	// 等待确认
	select {
	case pubAck := <-ack.Ok():
		return &PublishResult{
			Subject:   subject,
			Sequence:  pubAck.Sequence,
			Timestamp: time.Now(),
		}, nil
	case err := <-ack.Err():
		return &PublishResult{
			Subject: subject,
			Error:   err,
		}, err
	case <-ctx.Done():
		err := ctx.Err()
		return &PublishResult{
			Subject: subject,
			Error:   fmt.Errorf("发布超时: %w", err),
		}, err
	}
}

// PublishWithHeaders 发布带头部的消息
func (p *Publisher) PublishWithHeaders(subject string, headers map[string]string, data interface{}) (*PublishResult, error) {
	if err := p.Connect(); err != nil {
		return nil, err
	}

	// 序列化数据
	var payload []byte
	var err error

	switch v := data.(type) {
	case []byte:
		payload = v
	case string:
		payload = []byte(v)
	default:
		payload, err = json.Marshal(data)
		if err != nil {
			return nil, fmt.Errorf("序列化数据失败: %w", err)
		}
	}

	// 创建消息
	msg := &nats.Msg{
		Subject: subject,
		Data:    payload,
		Header:  make(nats.Header),
	}

	// 添加头部
	for k, v := range headers {
		msg.Header.Set(k, v)
	}

	// 发布消息
	ctx, cancel := context.WithTimeout(p.ctx, p.config.Timeout)
	defer cancel()

	ack, err := p.js.PublishMsgAsync(msg)
	if err != nil {
		return &PublishResult{
			Subject: subject,
			Error:   fmt.Errorf("发布消息失败: %w", err),
		}, err
	}

	// 等待确认
	select {
	case pubAck := <-ack.Ok():
		return &PublishResult{
			Subject:   subject,
			Sequence:  pubAck.Sequence,
			Timestamp: time.Now(),
		}, nil
	case err := <-ack.Err():
		return &PublishResult{
			Subject: subject,
			Error:   err,
		}, err
	case <-ctx.Done():
		err := ctx.Err()
		return &PublishResult{
			Subject: subject,
			Error:   fmt.Errorf("发布超时: %w", err),
		}, err
	}
}

// PublishBatch 批量发布消息
func (p *Publisher) PublishBatch(messages []Message) ([]*PublishResult, error) {
	if err := p.Connect(); err != nil {
		return nil, err
	}

	results := make([]*PublishResult, len(messages))

	for i, msg := range messages {
		if len(msg.Headers) > 0 {
			results[i], _ = p.PublishWithHeaders(msg.Subject, msg.Headers, msg.Data)
		} else {
			results[i], _ = p.Publish(msg.Subject, msg.Data)
		}
	}

	return results, nil
}

// GetStreamInfo 获取流信息
func (p *Publisher) GetStreamInfo(streamName string) (*nats.StreamInfo, error) {
	if err := p.Connect(); err != nil {
		return nil, err
	}

	return p.js.StreamInfo(streamName)
}

// ListStreams 列出所有流
func (p *Publisher) ListStreams() ([]*nats.StreamInfo, error) {
	if err := p.Connect(); err != nil {
		return nil, err
	}

	var streams []*nats.StreamInfo
	for stream := range p.js.StreamsInfo() {
		streams = append(streams, stream)
	}

	return streams, nil
}

// IsConnected 检查连接状态
func (p *Publisher) IsConnected() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.nc != nil && p.nc.IsConnected()
}

// Close 关闭发布器
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.cancel != nil {
		p.cancel()
	}

	if p.nc != nil {
		p.nc.Close()
		p.nc = nil
		p.js = nil
	}

	p.logger.Info("发布器已关闭")
	return nil
}

// GetConnectedURL 获取连接的URL
func (p *Publisher) GetConnectedURL() string {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.nc != nil && p.nc.IsConnected() {
		return p.nc.ConnectedUrl()
	}
	return ""
}

// GetStats 获取统计信息
func (p *Publisher) GetStats() map[string]interface{} {
	p.mu.RLock()
	defer p.mu.RUnlock()

	stats := make(map[string]interface{})
	stats["connected"] = p.IsConnected()
	stats["connected_url"] = p.GetConnectedURL()
	stats["streams_count"] = len(p.streams)

	if p.nc != nil {
		stats["status"] = p.nc.Status()
	}

	return stats
}
