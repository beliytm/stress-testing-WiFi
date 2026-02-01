package modules

import (
	"context"
	"fmt"
	"io"
	"line/core"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// 🔥 ИСПРАВЛЕННЫЙ модуль с РЕАЛЬНЫМ управлением потоками
type AggressiveLoadModule struct {
	totalThreads int
	counter      *core.TrafficCounter
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup

	// Метрики
	activeRequests     atomic.Int32
	totalRequests      atomic.Uint64
	failedRequests     atomic.Uint64
	successfulRequests atomic.Uint64
	timeoutRequests    atomic.Uint64
	connectionErrors   atomic.Uint64
	readErrors         atomic.Uint64

	// 🔥 КРИТИЧНО: Счётчики реальных worker'ов
	burstWorkers       atomic.Int32
	streamWorkers      atomic.Int32
	stuckBurstWorkers  atomic.Int32
	stuckStreamWorkers atomic.Int32

	// 🔥 НОВОЕ: Текущее количество запущенных worker'ов
	currentBurstWorkers  atomic.Int32
	currentStreamWorkers atomic.Int32
	nextWorkerID         atomic.Int32

	// Статистика соединений
	activeConnections atomic.Int32
	waitingForConn    atomic.Int32
	failedToConnect   atomic.Int32

	// Производительность
	bytesLastSecond    atomic.Uint64
	requestsLastSecond atomic.Uint64

	controlPanel *ControlPanel
	urls         []string

	// Мониторинг зависших потоков
	workerLastActivity map[int]time.Time
	workerMutex        sync.RWMutex
}

func (m *AggressiveLoadModule) Name() string {
	return "AggressiveLoad"
}

func (m *AggressiveLoadModule) Init() error {
	core.RegisterModule(m)
	return nil
}

func (m *AggressiveLoadModule) Execute() error {
	fmt.Print("\n💥 Количество потоков (100-5000): ")
	fmt.Scanln(&m.totalThreads)

	if m.totalThreads < 100 {
		m.totalThreads = 100
	}
	if m.totalThreads > 5000 {
		m.totalThreads = 5000
	}

	m.counter = core.NewTrafficCounter()
	m.ctx, m.cancel = context.WithCancel(context.Background())
	defer m.cancel()

	m.workerLastActivity = make(map[int]time.Time)

	m.controlPanel = NewControlPanel(m.totalThreads)

	m.urls = []string{
		// CacheFly - отличные серверы для тестов
		"http://cachefly.cachefly.net/10gb.test",
		"http://cachefly.cachefly.net/1gb.test",
		"http://cachefly.cachefly.net/100mb.test",

		// ThinkBroadband UK
		"http://ipv4.download.thinkbroadband.com/1GB.zip",
		"http://ipv4.download.thinkbroadband.com/512MB.zip",
		"http://ipv4.download.thinkbroadband.com/200MB.zip",
		"http://ipv4.download.thinkbroadband.com/100MB.zip",

		// Tele2 Netherlands
		"http://speedtest.tele2.net/1GB.zip",
		"http://speedtest.tele2.net/512MB.zip",
		"http://speedtest.tele2.net/100MB.zip",

		// OVH France (разные дата-центры)
		"http://proof.ovh.net/files/1Gb.dat",
		"http://proof.ovh.net/files/100Mb.dat",
		"http://rbx.proof.ovh.net/files/1Gb.dat",
		"http://rbx.proof.ovh.net/files/100Mb.dat",
		"http://gra.proof.ovh.net/files/1Gb.dat",
		"http://gra.proof.ovh.net/files/100Mb.dat",
		"http://sbg.proof.ovh.net/files/1Gb.dat",
		"http://bhs.proof.ovh.net/files/1Gb.dat",

		// Bouygues Telecom France
		"http://speedtest.bouygues.testdebit.info/1000M.iso",
		"http://speedtest.bouygues.testdebit.info/500M.iso",
		"http://speedtest.bouygues.testdebit.info/100M.iso",

		// Free.fr France
		"http://test-debit.free.fr/1024.rnd",
		"http://test-debit.free.fr/512.rnd",

		// Online.net France
		"http://ping.online.net/1000Mo.dat",
		"http://ping.online.net/100Mo.dat",

		// Hetzner Germany
		"http://speed.hetzner.de/1GB.bin",
		"http://speed.hetzner.de/100MB.bin",

		// DigitalOcean
		"http://speedtest-ams2.digitalocean.com/1gb.test",
		"http://speedtest-ams3.digitalocean.com/1gb.test",
		"http://speedtest-fra1.digitalocean.com/1gb.test",

		// Linode
		"http://speedtest.london.linode.com/100MB-london.bin",
		"http://speedtest.frankfurt.linode.com/100MB-frankfurt.bin",
	}

	m.printHeader()

	core.LogInfo("🔥 АГРЕССИВНЫЙ РЕЖИМ: запуск %d потоков", m.totalThreads)

	// 🔥 КРИТИЧНО: Запуск слушателя клавиш БЕЗ SmartOptimizer
	m.controlPanel.StartKeyboardListener(nil)

	// Запуск мониторинга
	go m.detailedMonitoring()
	go m.performanceMonitoring()
	go m.deadlockDetector()

	// 🔥 НОВОЕ: Динамический менеджер потоков
	go m.dynamicThreadManager()

	// Запуск начальных потоков
	go m.initialLaunch()
	go m.printStats()

	<-m.ctx.Done()
	return nil
}

func (m *AggressiveLoadModule) Stop() {
	if m.cancel != nil {
		core.LogInfo("🛑 Остановка модуля...")
		m.logFinalDiagnostics()
		m.cancel()
	}
}

// 🔥 НОВАЯ ФУНКЦИЯ: Запуск начальных потоков
func (m *AggressiveLoadModule) initialLaunch() {
	initialThreads := m.totalThreads
	burstCount := (initialThreads * 6) / 10
	streamCount := initialThreads - burstCount

	core.LogInfo("🚀 Старт burst потоков: %d", burstCount)

	for i := 0; i < burstCount; i++ {
		workerID := m.nextWorkerID.Add(1)
		m.wg.Add(1)
		go m.burstWorker(int(workerID))
		m.currentBurstWorkers.Add(1)

		if (i+1)%50 == 0 {
			core.LogInfo("   → Burst: запущено %d/%d потоков", i+1, burstCount)
			time.Sleep(10 * time.Millisecond)
		}
	}

	core.LogInfo("✅ Burst потоки запущены: %d", burstCount)
	core.LogInfo("🚀 Старт stream потоков: %d", streamCount)

	for i := 0; i < streamCount; i++ {
		workerID := m.nextWorkerID.Add(1)
		m.wg.Add(1)
		go m.streamWorker(int(workerID))
		m.currentStreamWorkers.Add(1)

		if (i+1)%50 == 0 {
			core.LogInfo("   → Stream: запущено %d/%d потоков", i+1, streamCount)
			time.Sleep(10 * time.Millisecond)
		}
	}

	core.LogInfo("✅ Все %d потоков запущены", initialThreads)
}

// 🔥 НОВАЯ ФУНКЦИЯ: Динамический менеджер потоков
func (m *AggressiveLoadModule) dynamicThreadManager() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			if m.controlPanel == nil {
				continue
			}

			targetThreads := m.controlPanel.GetCurrentThreads()
			currentBurst := m.currentBurstWorkers.Load()
			currentStream := m.currentStreamWorkers.Load()
			currentTotal := currentBurst + currentStream

			diff := targetThreads - currentTotal

			// Нужно добавить потоки
			if diff > 0 {
				// Распределение: 60% burst, 40% stream
				addBurst := (diff * 6) / 10
				addStream := diff - addBurst

				core.LogInfo("➕ Добавление потоков: +%d (burst:%d stream:%d)", diff, addBurst, addStream)

				// Добавляем burst worker'ов
				for i := int32(0); i < addBurst; i++ {
					workerID := m.nextWorkerID.Add(1)
					m.wg.Add(1)
					go m.burstWorker(int(workerID))
					m.currentBurstWorkers.Add(1)
				}

				// Добавляем stream worker'ов
				for i := int32(0); i < addStream; i++ {
					workerID := m.nextWorkerID.Add(1)
					m.wg.Add(1)
					go m.streamWorker(int(workerID))
					m.currentStreamWorkers.Add(1)
				}

				core.LogInfo("✅ Добавлено: %d потоков. Теперь: %d (burst:%d stream:%d)",
					diff, targetThreads, currentBurst+addBurst, currentStream+addStream)
			}

			// Нужно убрать потоки (пока просто логируем)
			if diff < 0 {
				core.LogWarning("⚠️ Уменьшение потоков не реализовано (нужно: -%d)", -diff)
			}
		}
	}
}

// 🔥 Burst Worker (БЕЗ изменений, но с правильным счётчиком)
func (m *AggressiveLoadModule) burstWorker(id int) {
	defer m.wg.Done()
	defer m.currentBurstWorkers.Add(-1) // 🔥 Уменьшаем при выходе

	m.burstWorkers.Add(1)
	defer m.burstWorkers.Add(-1)

	if id < 5 || id%100 == 0 {
		core.LogDebug("Burst Worker %d: старт", id)
	}

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        0,
			MaxIdleConnsPerHost: 1000, // 🔥 УВЕЛИЧЕНО до 1000!
			MaxConnsPerHost:     1000, // 🔥 УВЕЛИЧЕНО до 1000!
			IdleConnTimeout:     30 * time.Second,
			DisableKeepAlives:   true,
			DisableCompression:  true,
			DialContext: (&net.Dialer{
				Timeout:   2 * time.Second,
				KeepAlive: 0,
			}).DialContext,
			ResponseHeaderTimeout: 3 * time.Second,
		},
	}

	urlIndex := id % len(m.urls)
	requestCount := 0
	consecutiveErrors := 0
	maxErrors := 10

	for {
		select {
		case <-m.ctx.Done():
			if id < 5 || id%100 == 0 {
				core.LogDebug("Burst Worker %d: остановка (всего запросов: %d)", id, requestCount)
			}
			return
		default:
			if m.controlPanel != nil && m.controlPanel.IsPaused() {
				time.Sleep(100 * time.Millisecond)
				continue
			}

			m.updateWorkerActivity(id)

			success, errorType := m.shortBurst(client, m.urls[urlIndex], id)

			if success {
				requestCount++
				consecutiveErrors = 0

				if id < 3 && requestCount <= 5 {
					core.LogDebug("Burst Worker %d: успешный запрос #%d", id, requestCount)
				}
			} else {
				consecutiveErrors++

				if consecutiveErrors == 3 {
					core.LogWarning("Burst Worker %d: 3 ошибки подряд (тип: %s)", id, errorType)
				}

				if consecutiveErrors >= maxErrors {
					core.LogError("Burst Worker %d: %d ошибок подряд, переключение URL", id, maxErrors)
					urlIndex = (urlIndex + 1) % len(m.urls)
					consecutiveErrors = 0
					time.Sleep(1 * time.Second)
				}
			}

			if requestCount%10 == 0 && requestCount > 0 {
				urlIndex = (urlIndex + 1) % len(m.urls)
			}
		}
	}
}

// shortBurst - БЕЗ изменений
func (m *AggressiveLoadModule) shortBurst(client *http.Client, url string, workerID int) (bool, string) {
	m.activeRequests.Add(1)
	m.waitingForConn.Add(1)
	defer m.activeRequests.Add(-1)

	startTime := time.Now()

	req, err := http.NewRequestWithContext(m.ctx, "GET", url, nil)
	if err != nil {
		m.failedRequests.Add(1)
		m.waitingForConn.Add(-1)
		return false, "request_creation_error"
	}

	resp, err := client.Do(req)
	connTime := time.Since(startTime)
	m.waitingForConn.Add(-1)

	if err != nil {
		m.failedRequests.Add(1)

		errorType := "unknown_error"

		if netErr, ok := err.(net.Error); ok {
			if netErr.Timeout() {
				m.timeoutRequests.Add(1)
				errorType = "timeout"

				if workerID < 5 {
					core.LogWarning("Worker %d: TIMEOUT после %.2fs", workerID, connTime.Seconds())
				}
			}
		}

		if connTime > 3*time.Second {
			m.connectionErrors.Add(1)
			errorType = "slow_connection"

			if workerID < 5 {
				core.LogWarning("Worker %d: медленное соединение %.2fs", workerID, connTime.Seconds())
			}
		}

		m.failedToConnect.Add(1)
		return false, errorType
	}
	defer resp.Body.Close()

	m.activeConnections.Add(1)
	defer m.activeConnections.Add(-1)

	if workerID < 3 && connTime > 1*time.Second {
		core.LogDebug("Worker %d: соединение заняло %.2fs", workerID, connTime.Seconds())
	}

	m.totalRequests.Add(1)

	targetBytes := uint64(5*1024*1024 + (m.totalRequests.Load()%5)*1024*1024)

	buf := make([]byte, 256*1024)
	totalRead := uint64(0)
	readStart := time.Now()

	for totalRead < targetBytes {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			totalRead += uint64(n)
			m.bytesLastSecond.Add(uint64(n))
		}

		if err != nil {
			if err != io.EOF {
				m.readErrors.Add(1)
				if workerID < 5 && totalRead < 1024*1024 {
					core.LogWarning("Worker %d: ошибка чтения после %s",
						workerID, core.FormatBytes(totalRead))
				}
			}
			break
		}

		if time.Since(readStart) > 10*time.Second {
			m.stuckBurstWorkers.Add(1)
			core.LogWarning("Worker %d: ЗАВИСАНИЕ при чтении (прошло 10s)", workerID)
			time.Sleep(100 * time.Millisecond)
			m.stuckBurstWorkers.Add(-1)
			break
		}
	}

	if totalRead > 0 {
		m.counter.AddDownload(totalRead)
		m.successfulRequests.Add(1)
		m.requestsLastSecond.Add(1)
	}

	return totalRead > 0, "success"
}

// Stream Worker (с правильным счётчиком)
func (m *AggressiveLoadModule) streamWorker(id int) {
	defer m.wg.Done()
	defer m.currentStreamWorkers.Add(-1) // 🔥 Уменьшаем при выходе

	m.streamWorkers.Add(1)
	defer m.streamWorkers.Add(-1)

	if id%50 == 0 {
		core.LogDebug("Stream Worker %d: старт", id)
	}

	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:          0,
			MaxIdleConnsPerHost:   1000, // 🔥 УВЕЛИЧЕНО до 1000!
			MaxConnsPerHost:       1000, // 🔥 УВЕЛИЧЕНО до 1000!
			IdleConnTimeout:       90 * time.Second,
			DisableKeepAlives:     false,
			DisableCompression:    true,
			ResponseHeaderTimeout: 10 * time.Second,
		},
	}

	urlIndex := id % len(m.urls)
	requestCount := 0

	for {
		select {
		case <-m.ctx.Done():
			if id%50 == 0 {
				core.LogDebug("Stream Worker %d: остановка (запросов: %d)", id, requestCount)
			}
			return
		default:
			if m.controlPanel != nil && m.controlPanel.IsPaused() {
				time.Sleep(100 * time.Millisecond)
				continue
			}

			m.updateWorkerActivity(id)

			success := m.continuousStream(client, m.urls[urlIndex], id)

			if success {
				requestCount++
			}

			urlIndex = (urlIndex + 1) % len(m.urls)
		}
	}
}

// continuousStream - БЕЗ изменений
func (m *AggressiveLoadModule) continuousStream(client *http.Client, url string, workerID int) bool {
	m.activeRequests.Add(1)
	m.waitingForConn.Add(1)
	defer m.activeRequests.Add(-1)

	ctx, cancel := context.WithTimeout(m.ctx, 30*time.Second)
	defer cancel()

	startTime := time.Now()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		m.failedRequests.Add(1)
		m.waitingForConn.Add(-1)
		return false
	}

	resp, err := client.Do(req)
	connTime := time.Since(startTime)
	m.waitingForConn.Add(-1)

	if err != nil {
		m.failedRequests.Add(1)

		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			m.timeoutRequests.Add(1)
		}

		if connTime > 5*time.Second {
			m.connectionErrors.Add(1)
			if workerID%50 == 0 {
				core.LogWarning("Stream Worker %d: медленное соединение %.2fs", workerID, connTime.Seconds())
			}
		}

		m.failedToConnect.Add(1)
		return false
	}
	defer resp.Body.Close()

	m.activeConnections.Add(1)
	defer m.activeConnections.Add(-1)

	m.totalRequests.Add(1)

	buf := make([]byte, 1024*1024)
	totalRead := uint64(0)
	lastLog := time.Now()

	for {
		select {
		case <-ctx.Done():
			if totalRead > 0 {
				m.counter.AddDownload(totalRead)
				m.successfulRequests.Add(1)
			}
			return totalRead > 0
		default:
			n, err := resp.Body.Read(buf)
			if n > 0 {
				totalRead += uint64(n)
				m.bytesLastSecond.Add(uint64(n))

				firstStreamWorker := m.nextWorkerID.Load() - m.currentStreamWorkers.Load()
				if workerID == int(firstStreamWorker) && time.Since(lastLog) > 5*time.Second {
					core.LogDebug("Stream Worker %d: загружено %s", workerID, core.FormatBytes(totalRead))
					lastLog = time.Now()
				}
			}

			if err != nil {
				if err == io.EOF {
					m.counter.AddDownload(totalRead)
					m.successfulRequests.Add(1)
					return true
				}

				m.readErrors.Add(1)
				if totalRead > 0 {
					m.counter.AddDownload(totalRead)
				}
				return totalRead > 0
			}
		}
	}
}

// Мониторинг и остальные функции - БЕЗ ИЗМЕНЕНИЙ
func (m *AggressiveLoadModule) detailedMonitoring() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	lastTotal := uint64(0)
	lastFailed := uint64(0)
	lastSuccess := uint64(0)

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			total := m.totalRequests.Load()
			failed := m.failedRequests.Load()
			success := m.successfulRequests.Load()
			timeouts := m.timeoutRequests.Load()
			connErrors := m.connectionErrors.Load()
			readErrors := m.readErrors.Load()

			totalDiff := total - lastTotal
			failedDiff := failed - lastFailed
			successDiff := success - lastSuccess

			successRate := float64(0)
			if total > 0 {
				successRate = (float64(success) / float64(total)) * 100
			}

			// 🔥 НОВОЕ: Показываем реальное количество worker'ов
			currentBurst := m.currentBurstWorkers.Load()
			currentStream := m.currentStreamWorkers.Load()
			currentTotal := currentBurst + currentStream

			core.LogInfo("📊 ДЕТАЛЬНАЯ СТАТИСТИКА:")
			core.LogInfo("   Запросов за 5с: %d (успешно: %d, ошибки: %d)",
				totalDiff, successDiff, failedDiff)
			core.LogInfo("   Всего: Total=%d Success=%d (%.1f%%) Failed=%d",
				total, success, successRate, failed)
			core.LogInfo("   Ошибки: Timeout=%d ConnError=%d ReadError=%d",
				timeouts, connErrors, readErrors)
			core.LogInfo("   🔥 РЕАЛЬНЫЕ Worker'ы: Burst=%d Stream=%d ВСЕГО=%d",
				currentBurst, currentStream, currentTotal)
			core.LogInfo("   Соединения: Active=%d Waiting=%d FailedConn=%d",
				m.activeConnections.Load(), m.waitingForConn.Load(), m.failedToConnect.Load())

			waiting := m.waitingForConn.Load()
			if waiting > currentTotal/4 {
				core.LogWarning("⚠️ МНОГО ПОТОКОВ ЖДУТ СОЕДИНЕНИЯ: %d (это %.0f%%)",
					waiting,
					float64(waiting)/float64(currentTotal)*100)
				core.LogWarning("💡 РЕШЕНИЕ: Увеличить MaxConnsPerHost или добавить URL")
			}

			if successRate < 50 && total > 100 {
				core.LogWarning("⚠️ НИЗКИЙ ПРОЦЕНТ УСПЕШНЫХ ЗАПРОСОВ: %.1f%%", successRate)
			}

			if timeouts > total/2 && total > 50 {
				core.LogWarning("⚠️ МНОГО ТАЙМАУТОВ: %d (%.0f%%)", timeouts, float64(timeouts)/float64(total)*100)
			}

			lastTotal = total
			lastFailed = failed
			lastSuccess = success
		}
	}
}

func (m *AggressiveLoadModule) performanceMonitoring() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			bytes := m.bytesLastSecond.Swap(0)
			requests := m.requestsLastSecond.Swap(0)

			if requests > 0 {
				avgPerRequest := bytes / requests
				core.LogDebug("⚡ За секунду: %s, %d req, avg %s/req",
					core.FormatSpeed(float64(bytes)),
					requests,
					core.FormatBytes(avgPerRequest))
			}
		}
	}
}

func (m *AggressiveLoadModule) deadlockDetector() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.workerMutex.RLock()
			threshold := time.Now().Add(-30 * time.Second)
			deadCount := 0

			currentTotal := m.currentBurstWorkers.Load() + m.currentStreamWorkers.Load()

			for workerID, lastTime := range m.workerLastActivity {
				if lastTime.Before(threshold) {
					deadCount++
					if deadCount <= 5 {
						core.LogWarning("💀 Worker %d: нет активности >30s (последнее: %s)",
							workerID, lastTime.Format("15:04:05"))
					}
				}
			}

			m.workerMutex.RUnlock()

			if deadCount > 0 {
				core.LogWarning("💀 МЁРТВЫХ ПОТОКОВ: %d из %d (%.1f%%)",
					deadCount, currentTotal, float64(deadCount)/float64(currentTotal)*100)
			}
		}
	}
}

func (m *AggressiveLoadModule) updateWorkerActivity(workerID int) {
	m.workerMutex.Lock()
	m.workerLastActivity[workerID] = time.Now()
	m.workerMutex.Unlock()
}

func (m *AggressiveLoadModule) logFinalDiagnostics() {
	total := m.totalRequests.Load()
	success := m.successfulRequests.Load()
	failed := m.failedRequests.Load()
	timeouts := m.timeoutRequests.Load()
	connErrors := m.connectionErrors.Load()
	readErrors := m.readErrors.Load()

	currentBurst := m.currentBurstWorkers.Load()
	currentStream := m.currentStreamWorkers.Load()

	core.LogInfo("═══════════════════════════════════════")
	core.LogInfo("ФИНАЛЬНАЯ ДИАГНОСТИКА")
	core.LogInfo("═══════════════════════════════════════")
	core.LogInfo("Всего запросов: %d", total)
	core.LogInfo("Успешных: %d (%.1f%%)", success, float64(success)/float64(total)*100)
	core.LogInfo("Ошибок: %d (%.1f%%)", failed, float64(failed)/float64(total)*100)
	core.LogInfo("  - Таймауты: %d", timeouts)
	core.LogInfo("  - Ошибки соединения: %d", connErrors)
	core.LogInfo("  - Ошибки чтения: %d", readErrors)
	core.LogInfo("Burst потоков: %d", currentBurst)
	core.LogInfo("Stream потоков: %d", currentStream)
	core.LogInfo("ВСЕГО потоков: %d", currentBurst+currentStream)
	core.LogInfo("═══════════════════════════════════════")
}

func (m *AggressiveLoadModule) printHeader() {
	fmt.Print("\033[?1049h")
	fmt.Print("\033[2J\033[H")
	fmt.Println("╔════════════════════════════════════════════════╗")
	fmt.Println("║   🔥 ДИНАМИЧЕСКОЕ УПРАВЛЕНИЕ ПОТОКАМИ 🔥      ║")
	fmt.Println("╠════════════════════════════════════════════════╣")
	fmt.Printf("║  Начальных потоков: %-26d ║\n", m.totalThreads)
	fmt.Println("║  MaxConnsPerHost: 1000 (МАКСИМУМ!)             ║")
	fmt.Println("║  Динамическое добавление: ВКЛЮЧЕНО             ║")
	fmt.Println("╠════════════════════════════════════════════════╣")
	fmt.Println("║  [↑] +50 потоков  [↓] -50  [P] Пауза [Q] Выход║")
	fmt.Println("╚════════════════════════════════════════════════╝")
}

func (m *AggressiveLoadModule) printStats() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	var lastDown, lastUp uint64
	lastTime := time.Now()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			down, up, duration := m.counter.GetStats()
			now := time.Now()
			elapsed := now.Sub(lastTime).Seconds()

			downSpeed := float64(down-lastDown) / elapsed
			upSpeed := float64(up-lastUp) / elapsed

			active := m.activeRequests.Load()
			requests := m.totalRequests.Load()
			failed := m.failedRequests.Load()
			success := m.successfulRequests.Load()
			waiting := m.waitingForConn.Load()

			currentBurst := m.currentBurstWorkers.Load()
			currentStream := m.currentStreamWorkers.Load()
			currentTotal := currentBurst + currentStream

			m.drawDiagnosticStats(downSpeed, upSpeed, down, up, active, waiting, requests, success, failed, currentBurst, currentStream, currentTotal, int(duration.Seconds()))

			lastDown = down
			lastUp = up
			lastTime = now
		}
	}
}

func (m *AggressiveLoadModule) drawDiagnosticStats(downSpeed, upSpeed float64, downTotal, upTotal uint64, active, waiting int32, requests, success, failed uint64, burstCount, streamCount, totalCount int32, seconds int) {
	maxSpeed := 125.0 * 1024 * 1024
	downPercent := int((downSpeed / maxSpeed) * 50)
	if downPercent > 50 {
		downPercent = 50
	}

	downBar := ""
	for i := 0; i < 50; i++ {
		if i < downPercent {
			downBar += "█"
		} else {
			downBar += "░"
		}
	}

	var output string
	output += "\033[H\033[2J"

	if m.controlPanel != nil {
		output += m.controlPanel.DrawControlPanel("") + "\n\n"
	}

	output += "╔════════════════════════════════════════════════╗\n"
	output += fmt.Sprintf("║  ⬇️  Download: %-12s %-19s║\n", core.FormatSpeed(downSpeed), core.FormatBytes(downTotal))
	output += fmt.Sprintf("║  %s ║\n", downBar)
	output += "╠════════════════════════════════════════════════╣\n"

	var successRate float64
	if requests > 0 {
		successRate = float64(success) / float64(requests) * 100
	}

	activeConns := m.activeConnections.Load()

	output += "║  📊 АКТИВНОСТЬ:                                ║\n"
	output += fmt.Sprintf("║     🔥 РЕАЛЬНЫЕ Worker'ы: %d (B:%d S:%d)       ║\n",
		totalCount, burstCount, streamCount)
	output += fmt.Sprintf("║     Активных запросов: %-23d ║\n", active)
	output += fmt.Sprintf("║     Соединений: %4d  Ожидают: %4d            ║\n",
		activeConns, waiting)

	output += "╠════════════════════════════════════════════════╣\n"
	output += "║  📈 СТАТИСТИКА ЗАПРОСОВ:                       ║\n"
	output += fmt.Sprintf("║     Всего: %-6d  Успешно: %-6d (%.0f%%)      ║\n",
		requests, success, successRate)
	output += fmt.Sprintf("║     Ошибок: %-5d  Таймауты: %-5d            ║\n",
		failed, m.timeoutRequests.Load())

	if waiting > totalCount/4 {
		output += fmt.Sprintf("║  ⚠️  МНОГО ЖДУЩИХ: %d (%.0f%%) → MaxConns?      ║\n",
			waiting, float64(waiting)/float64(totalCount)*100)
	}

	if successRate < 70 && requests > 50 {
		output += fmt.Sprintf("║  ⚠️  НИЗКИЙ SUCCESS RATE: %.0f%%                    ║\n", successRate)
	}

	output += "╠════════════════════════════════════════════════╣\n"
	output += fmt.Sprintf("║  ⏱️  Время: %02d:%02d:%02d                             ║\n",
		seconds/3600, (seconds%3600)/60, seconds%60)
	output += "╚════════════════════════════════════════════════╝\n"

	fmt.Print(output)
}

func init() {
	(&AggressiveLoadModule{}).Init()
}
