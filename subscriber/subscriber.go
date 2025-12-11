package subscriber

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
)

// StreamConfig 定义Stream配置
type StreamConfig struct {
	Name     string   `json:"name"`
	Subjects []string `json:"subjects"`
}

// Config 订阅器配置
type Config struct {
	NATSURL       string         `json:"nats_url"`
	Streams       []StreamConfig `json:"streams"`
	DurableName   string         `json:"durable_name"`
	ReconnectWait time.Duration  `json:"reconnect_wait"`
}

// MessageHandler 消息处理函数类型
// 返回值：error - 处理错误时返回error，成功时返回nil
// 注意：根据返回的error自动确认，成功时Ack，失败时不确认（让消息重新投递）
type MessageHandler func(msg *nats.Msg) error

// Subscriber JetStream订阅器
type Subscriber struct {
	config        Config
	nc            *nats.Conn
	js            nats.JetStreamContext
	handler       MessageHandler
	subscriptions []*nats.Subscription
	mu            sync.RWMutex
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	logger        *zap.Logger
}

// NewSubscriber 创建新的订阅器
func NewSubscriber(config Config, handler MessageHandler) (*Subscriber, error) {
	if config.NATSURL == "" {
		config.NATSURL = nats.DefaultURL
	}
	if config.DurableName == "" {
		config.DurableName = "default_consumer"
	}
	if config.ReconnectWait == 0 {
		config.ReconnectWait = 2 * time.Second
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Subscriber{
		config:  config,
		handler: handler,
		ctx:     ctx,
		cancel:  cancel,
		logger:  zap.NewNop(), // 默认使用空日志器
	}, nil
}

// SetLogger 设置日志器
func (s *Subscriber) SetLogger(logger *zap.Logger) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logger = logger
}

// Start 启动订阅器
func (s *Subscriber) Start() error {
	// 连接NATS
	nc, err := nats.Connect(s.config.NATSURL,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(s.config.ReconnectWait),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			s.logger.Error("NATS连接断开", zap.Error(err))
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			s.logger.Info("NATS重新连接成功")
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

	s.nc = nc
	s.js = js

	// 为每个Stream启动订阅协程
	for _, stream := range s.config.Streams {
		s.wg.Add(1)
		go s.subscribeStream(stream)
	}

	s.logger.Info("JetStream订阅器启动成功", zap.Int("stream_count", len(s.config.Streams)))
	return nil
}

// subscribeStream 订阅单个Stream的所有Subjects
func (s *Subscriber) subscribeStream(stream StreamConfig) {
	defer s.wg.Done()

	s.logger.Info("开始订阅Stream", zap.String("stream", stream.Name))

	for _, subject := range stream.Subjects {
		s.wg.Add(1)
		go s.subscribeSubject(stream.Name, subject)
	}
}

// subscribeSubject 订阅单个Subject
func (s *Subscriber) subscribeSubject(streamName, subject string) {
	defer s.wg.Done()

	for {
		select {
		case <-s.ctx.Done():
			s.logger.Info("停止订阅", zap.String("stream", streamName), zap.String("subject", subject))
			return
		default:
			// 生成唯一的durable名称
			safeSubj := strings.ReplaceAll(subject, ".", "_")
			durableName := fmt.Sprintf("%s_%s_%s", s.config.DurableName, streamName, safeSubj)

			// 构建订阅选项
			opts := []nats.SubOpt{
				nats.Durable(durableName),
				nats.BindStream(streamName),
				nats.ManualAck(), // 使用手工确认模式以便智能确认
			}

			sub, err := s.js.Subscribe(
				subject,
				s.messageCallback,
				opts...,
			)

			if err != nil {
				s.logger.Warn("订阅失败，5秒后重试", zap.String("stream", streamName), zap.String("subject", subject), zap.Error(err))
				time.Sleep(5 * time.Second)
				continue
			}

			s.logger.Info("订阅成功", zap.String("stream", streamName), zap.String("subject", subject))

			// 保存订阅引用
			s.mu.Lock()
			s.subscriptions = append(s.subscriptions, sub)
			s.mu.Unlock()

			// 等待上下文取消
			<-s.ctx.Done()
			return
		}
	}
}

// messageCallback 消息回调处理
func (s *Subscriber) messageCallback(msg *nats.Msg) {
	s.logger.Info("收到消息", zap.String("subject", msg.Subject), zap.Any("stream", msg))

	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("消息处理panic", zap.Any("panic", r), zap.String("subject", msg.Subject))
			// panic时不确认消息，让其重新投递
		}
	}()

	// 调用用户处理函数
	err := s.handler(msg)

	// 智能确认机制：成功时Ack，失败时不确认（让消息重新投递）
	if err != nil {
		s.logger.Error("消息处理失败，不确认消息", zap.Error(err), zap.String("subject", msg.Subject))
		// 不调用Nak()，让消息自然超时重新投递
	} else {
		s.logger.Info("消息处理成功，确认消息", zap.String("subject", msg.Subject))
		err := msg.Ack()
		if err != nil {
			s.logger.Error("确认消息失败", zap.Error(err), zap.String("subject", msg.Subject))
		}
	}
}

// Stop 停止订阅器
func (s *Subscriber) Stop() error {
	s.logger.Info("正在停止JetStream订阅器")

	// 取消上下文
	s.cancel()

	// 等待所有协程结束
	s.wg.Wait()

	// 关闭所有订阅
	s.mu.Lock()
	for _, sub := range s.subscriptions {
		if err := sub.Unsubscribe(); err != nil {
			s.logger.Error("取消订阅失败", zap.Error(err))
		}
	}
	s.subscriptions = nil
	s.mu.Unlock()

	// 关闭NATS连接
	if s.nc != nil {
		s.nc.Close()
	}

	s.logger.Info("JetStream订阅器已停止")
	return nil
}

// IsConnected 检查连接状态
func (s *Subscriber) IsConnected() bool {
	return s.nc != nil && s.nc.IsConnected()
}

// GetSubscriptionCount 获取当前订阅数量
func (s *Subscriber) GetSubscriptionCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.subscriptions)
}

// StartSingleWorker 启动订阅器（每个Stream使用单协程处理所有Subjects）
// 保持现有 Start 逻辑不变，调用者可选择使用该方法以减少协程数量。
func (s *Subscriber) StartSingleWorker() error {
	// 连接NATS
	nc, err := nats.Connect(s.config.NATSURL,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(s.config.ReconnectWait),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			s.logger.Error("NATS连接断开", zap.Error(err))
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			s.logger.Info("NATS重新连接成功")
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

	s.nc = nc
	s.js = js

	// 为每个Stream启动单协程订阅
	for _, stream := range s.config.Streams {
		s.wg.Add(1)
		go s.subscribeStreamSingleWorker(stream)
	}

	s.logger.Info("JetStream订阅器启动成功(单协程)", zap.Int("stream_count", len(s.config.Streams)))
	return nil
}

// subscribeStreamSingleWorker 以单协程订阅并管理该Stream的所有Subjects
// - 为每个subject进行一次订阅尝试，失败的会在同一协程内重试
// - 所有subject订阅成功后，阻塞等待上下文取消
func (s *Subscriber) subscribeStreamSingleWorker(stream StreamConfig) {
	defer s.wg.Done()

	s.logger.Info("开始订阅Stream(单协程)", zap.String("stream", stream.Name))

	// 记录每个subject的订阅状态
	subjectDone := make(map[string]bool, len(stream.Subjects))
	for _, subj := range stream.Subjects {
		subjectDone[subj] = false
	}

	for {
		select {
		case <-s.ctx.Done():
			s.logger.Info("停止订阅(单协程)", zap.String("stream", stream.Name))
			return
		default:
			// 逐个尝试未订阅成功的subject
			allOK := true
			for subject, done := range subjectDone {
				if done {
					continue
				}

				// 生成唯一的durable名称（与原实现保持一致）
				safeSubj := strings.ReplaceAll(subject, ".", "_")
				durableName := fmt.Sprintf("%s_%s_%s", s.config.DurableName, stream.Name, safeSubj)

				opts := []nats.SubOpt{
					nats.Durable(durableName),
					nats.BindStream(stream.Name),
					nats.ManualAck(),
				}

				sub, err := s.js.Subscribe(subject, s.messageCallback, opts...)
				if err != nil {
					s.logger.Warn("订阅失败，5秒后重试", zap.String("stream", stream.Name), zap.String("subject", subject), zap.Error(err))
					allOK = false
					continue
				}

				s.logger.Info("订阅成功", zap.String("stream", stream.Name), zap.String("subject", subject))

				s.mu.Lock()
				s.subscriptions = append(s.subscriptions, sub)
				s.mu.Unlock()

				subjectDone[subject] = true
			}

			if allOK {
				// 全部订阅成功，等待上下文取消
				<-s.ctx.Done()
				s.logger.Info("上下文取消，结束Stream(单协程)", zap.String("stream", stream.Name))
				return
			}

			// 存在失败，稍后重试
			select {
			case <-s.ctx.Done():
				s.logger.Info("上下文取消，结束Stream(单协程)", zap.String("stream", stream.Name))
				return
			case <-time.After(5 * time.Second):
			}
		}
	}
}
