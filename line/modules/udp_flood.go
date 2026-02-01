package modules

import (
	"context"
	"crypto/rand"
	"fmt"
	"line/core"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// 📌 UDP Flood модуль (имитация торрент DHT)
type UDPFloodModule struct {
	threads     int
	targets     []string
	counter     *core.TrafficCounter
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	activeConns atomic.Int32
	packetsSent atomic.Uint64
}

func (m *UDPFloodModule) Name() string {
	return "UDPFlood"
}

func (m *UDPFloodModule) Init() error {
	// НЕ регистрируем автоматически - только по запросу
	return nil
}

func (m *UDPFloodModule) Execute() error {
	return nil
}

func (m *UDPFloodModule) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
}

// Start запускает UDP flood
func (m *UDPFloodModule) Start(threads int, counter *core.TrafficCounter, ctx context.Context) {
	m.threads = threads
	m.counter = counter
	m.ctx = ctx
	
	// Публичные DNS серверы для UDP тестирования
	m.targets = []string{
		"8.8.8.8:53",       // Google DNS
		"8.8.4.4:53",       // Google DNS
		"1.1.1.1:53",       // Cloudflare DNS
		"1.0.0.1:53",       // Cloudflare DNS
		"208.67.222.222:53", // OpenDNS
		"208.67.220.220:53", // OpenDNS
	}
	
	fmt.Printf("🔵 UDP: Запуск %d потоков\n", m.threads)
	
	for i := 0; i < m.threads; i++ {
		m.wg.Add(1)
		go m.udpWorker(i)
	}
}

// Wait ждёт завершения всех потоков
func (m *UDPFloodModule) Wait() {
	m.wg.Wait()
}

// udpWorker - рабочий поток UDP
func (m *UDPFloodModule) udpWorker(id int) {
	defer m.wg.Done()
	
	// Создание UDP соединения
	conn, err := net.Dial("udp", m.targets[id%len(m.targets)])
	if err != nil {
		return
	}
	defer conn.Close()
	
	// Буфер данных (имитация торрент-пакета)
	data := make([]byte, 512) // Стандартный размер UDP пакета
	rand.Read(data)
	
	m.activeConns.Add(1)
	defer m.activeConns.Add(-1)
	
	targetIndex := 0
	
	for {
		select {
		case <-m.ctx.Done():
			return
		default:
			// Переключение между целями
			if targetIndex%100 == 0 {
				conn.Close()
				conn, err = net.Dial("udp", m.targets[targetIndex%len(m.targets)])
				if err != nil {
					time.Sleep(100 * time.Millisecond)
					continue
				}
			}
			
			// Отправка пакета
			n, err := conn.Write(data)
			if err == nil && n > 0 {
				m.counter.AddUpload(uint64(n))
				m.packetsSent.Add(1)
			}
			
			targetIndex++
			
			// Небольшая задержка чтобы не перегрузить систему
			time.Sleep(1 * time.Millisecond)
		}
	}
}

// GetStats возвращает статистику
func (m *UDPFloodModule) GetStats() (packets uint64, active int32) {
	return m.packetsSent.Load(), m.activeConns.Load()
}