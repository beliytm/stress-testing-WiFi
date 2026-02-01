package modules

import (
	"context"
	"fmt"
	"io"
	"line/core"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// 🧠 Умная система управления нагрузкой
type SmartLoadBalancer struct {
	activeWorkers  atomic.Int32
	targetWorkers  atomic.Int32
	stuckWorkers   atomic.Int32
	totalRequests  atomic.Uint64
	failedRequests atomic.Uint64

	// Пулы клиентов для разных URL
	clientPools []*http.Client
	urlRotation atomic.Uint32
}

// NewSmartLoadBalancer создаёт умный балансировщик
func NewSmartLoadBalancer(urlCount int) *SmartLoadBalancer {
	lb := &SmartLoadBalancer{
		clientPools: make([]*http.Client, urlCount),
	}

	// Создаём отдельный клиент для каждого URL
	for i := 0; i < urlCount; i++ {
		lb.clientPools[i] = &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				// 🔥 КРИТИЧНО: Убираем все лимиты!
				MaxIdleConns:          0,    // Без лимита
				MaxIdleConnsPerHost:   1000, // Много соединений на хост
				MaxConnsPerHost:       1000, // Много одновременных соединений
				IdleConnTimeout:       90 * time.Second,
				DisableKeepAlives:     false,
				DisableCompression:    true,
				ResponseHeaderTimeout: 10 * time.Second,
				ExpectContinueTimeout: 1 * time.Second,
				// 🔥 Отключаем HTTP/2 для большей контролируемости
				ForceAttemptHTTP2: false,
			},
		}
	}

	return lb
}

// GetNextClient возвращает следующий клиент (round-robin)
func (lb *SmartLoadBalancer) GetNextClient() (*http.Client, int) {
	index := int(lb.urlRotation.Add(1) % uint32(len(lb.clientPools)))
	return lb.clientPools[index], index
}

// MarkWorkerActive увеличивает счётчик активных worker'ов
func (lb *SmartLoadBalancer) MarkWorkerActive() {
	lb.activeWorkers.Add(1)
}

// MarkWorkerInactive уменьшает счётчик активных worker'ов
func (lb *SmartLoadBalancer) MarkWorkerInactive() {
	lb.activeWorkers.Add(-1)
}

// MarkWorkerStuck помечает worker как застрявший
func (lb *SmartLoadBalancer) MarkWorkerStuck() {
	lb.stuckWorkers.Add(1)
}

// UnmarkWorkerStuck убирает отметку "застрявший"
func (lb *SmartLoadBalancer) UnmarkWorkerStuck() {
	lb.stuckWorkers.Add(-1)
}

// GetStats возвращает статистику
func (lb *SmartLoadBalancer) GetStats() (active, stuck int32, requests, failed uint64) {
	return lb.activeWorkers.Load(),
		lb.stuckWorkers.Load(),
		lb.totalRequests.Load(),
		lb.failedRequests.Load()
}

// 🔥 Оптимизированный NetLoad модуль
type NetLoadModuleOptimized struct {
	totalThreads int
	mode         string
	httpThreads  int
	udpThreads   int
	wsThreads    int
	urls         []string
	counter      *core.TrafficCounter
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup

	loadBalancer   *SmartLoadBalancer
	controlPanel   *ControlPanel
	smartOptimizer *SmartOptimizer

	// Система мониторинга здоровья
	healthMonitor *HealthMonitor
}

// HealthMonitor следит за здоровьем потоков
type HealthMonitor struct {
	lastSuccessTime map[int]time.Time
	mutex           sync.RWMutex
	deadWorkers     atomic.Int32
}

func NewHealthMonitor() *HealthMonitor {
	return &HealthMonitor{
		lastSuccessTime: make(map[int]time.Time),
	}
}

// RecordSuccess записывает успешное выполнение worker'а
func (hm *HealthMonitor) RecordSuccess(workerID int) {
	hm.mutex.Lock()
	defer hm.mutex.Unlock()
	hm.lastSuccessTime[workerID] = time.Now()
}

// CheckDeadWorkers проверяет "мёртвые" потоки (нет активности >30 сек)
func (hm *HealthMonitor) CheckDeadWorkers() int {
	hm.mutex.RLock()
	defer hm.mutex.RUnlock()

	deadCount := 0
	threshold := time.Now().Add(-30 * time.Second)

	for _, lastTime := range hm.lastSuccessTime {
		if lastTime.Before(threshold) {
			deadCount++
		}
	}

	hm.deadWorkers.Store(int32(deadCount))
	return deadCount
}

// Execute - главный метод запуска
func (m *NetLoadModuleOptimized) Execute() error {
	core.LogInfo("NetLoad OPTIMIZED модуль запущен")

	m.askParameters()
	m.counter = core.NewTrafficCounter()
	m.ctx, m.cancel = context.WithCancel(context.Background())
	defer m.cancel()

	// 🧠 Создание умного балансировщика
	m.loadBalancer = NewSmartLoadBalancer(len(m.urls))
	m.healthMonitor = NewHealthMonitor()

	m.controlPanel = NewControlPanel(m.totalThreads)
	m.smartOptimizer = NewSmartOptimizer(m.controlPanel, int32(m.totalThreads))

	m.controlPanel.StartKeyboardListener(m.smartOptimizer)
	m.printHeader()

	// 🔥 Запуск с умной стратегией
	go m.intelligentStart()

	// 🔥 Мониторинг здоровья потоков
	go m.monitorHealth()

	go m.printStats()

	<-m.ctx.Done()
	return nil
}

// intelligentStart - умный старт с контролем качества
func (m *NetLoadModuleOptimized) intelligentStart() {
	targetHTTP := m.httpThreads

	// Начинаем с малого количества
	currentWorkers := 50
	m.httpThreads = currentWorkers

	core.LogInfo("🧠 Умный старт: начало с %d потоков, цель: %d", currentWorkers, targetHTTP)

	// Запуск начальных worker'ов
	for i := 0; i < currentWorkers; i++ {
		m.wg.Add(1)
		go m.smartHTTPWorker(i)
	}

	// 🔥 Умное наращивание: добавляем потоки только если предыдущие работают
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			if currentWorkers >= targetHTTP {
				core.LogInfo("🎯 Достигнута цель: %d потоков", currentWorkers)
				return
			}

			// Проверяем здоровье текущих worker'ов
			active, stuck, requests, failed := m.loadBalancer.GetStats()
			deadWorkers := m.healthMonitor.CheckDeadWorkers()

			core.LogInfo("📊 Статус: Active=%d Stuck=%d Dead=%d Requests=%d Failed=%d",
				active, stuck, deadWorkers, requests, failed)

			// 🧠 УМНАЯ ЛОГИКА: добавляем только если система здорова
			healthyRatio := float64(active-stuck-int32(deadWorkers)) / float64(currentWorkers)

			var addCount int
			if healthyRatio > 0.8 {
				// Отличное здоровье - агрессивно добавляем
				addCount = 100
				core.LogInfo("✅ Отличное здоровье (%.0f%%) - добавляем %d потоков", healthyRatio*100, addCount)
			} else if healthyRatio > 0.6 {
				// Хорошее здоровье - умеренно добавляем
				addCount = 50
				core.LogInfo("✅ Хорошее здоровье (%.0f%%) - добавляем %d потоков", healthyRatio*100, addCount)
			} else if healthyRatio > 0.4 {
				// Среднее здоровье - осторожно добавляем
				addCount = 20
				core.LogInfo("⚠️ Среднее здоровье (%.0f%%) - добавляем %d потоков", healthyRatio*100, addCount)
			} else {
				// Плохое здоровье - НЕ добавляем
				core.LogWarning("🔴 Плохое здоровье (%.0f%%) - пауза", healthyRatio*100)
				continue
			}

			// Ограничиваем целью
			if currentWorkers+addCount > targetHTTP {
				addCount = targetHTTP - currentWorkers
			}

			// Добавляем новые worker'ы
			for i := 0; i < addCount; i++ {
				workerID := currentWorkers + i
				m.wg.Add(1)
				go m.smartHTTPWorker(workerID)
			}

			currentWorkers += addCount
			m.httpThreads = currentWorkers
			m.controlPanel.currentThreads.Store(int32(currentWorkers))

			core.LogInfo("➕ Добавлено %d потоков, всего: %d", addCount, currentWorkers)
		}
	}
}

// smartHTTPWorker - умный HTTP worker с контролем таймаутов
func (m *NetLoadModuleOptimized) smartHTTPWorker(workerID int) {
	defer m.wg.Done()

	core.LogDebug("Worker %d запущен", workerID)

	// Каждый worker получает свой клиент и URL
	client, urlIndex := m.loadBalancer.GetNextClient()
	url := m.urls[urlIndex]

	consecutiveFailures := 0
	maxFailures := 5

	for {
		select {
		case <-m.ctx.Done():
			return
		default:
			// Пропускаем если пауза
			if m.controlPanel != nil && m.controlPanel.IsPaused() {
				time.Sleep(500 * time.Millisecond)
				continue
			}

			// 🔥 Умная загрузка с таймаутами
			success := m.smartDownload(client, url, workerID)

			if success {
				consecutiveFailures = 0
				m.healthMonitor.RecordSuccess(workerID)
			} else {
				consecutiveFailures++

				// Если слишком много ошибок подряд - переключаемся на другой URL
				if consecutiveFailures >= maxFailures {
					core.LogWarning("Worker %d: %d ошибок подряд, переключение URL", workerID, consecutiveFailures)
					client, urlIndex = m.loadBalancer.GetNextClient()
					url = m.urls[urlIndex]
					consecutiveFailures = 0
					time.Sleep(1 * time.Second)
				}
			}

			// Небольшая задержка между запросами
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// smartDownload - умная загрузка с контролем времени
func (m *NetLoadModuleOptimized) smartDownload(client *http.Client, url string, workerID int) bool {
	m.loadBalancer.MarkWorkerActive()
	defer m.loadBalancer.MarkWorkerInactive()

	// Создаём контекст с таймаутом для запроса
	reqCtx, cancel := context.WithTimeout(m.ctx, 25*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, "GET", url, nil)
	if err != nil {
		m.loadBalancer.failedRequests.Add(1)
		return false
	}

	// Добавляем заголовки для лучшей производительности
	req.Header.Set("Accept-Encoding", "identity") // Без сжатия
	req.Header.Set("Connection", "keep-alive")

	startTime := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		m.loadBalancer.failedRequests.Add(1)

		// Если запрос завис - помечаем worker как stuck
		if time.Since(startTime) > 20*time.Second {
			m.loadBalancer.MarkWorkerStuck()
			time.Sleep(100 * time.Millisecond)
			m.loadBalancer.UnmarkWorkerStuck()
		}

		return false
	}
	defer resp.Body.Close()

	m.loadBalancer.totalRequests.Add(1)

	// 🔥 Читаем с контролем времени
	buf := make([]byte, 512*1024) // 512KB буфер
	downloadTimeout := time.NewTimer(20 * time.Second)
	defer downloadTimeout.Stop()

	totalRead := uint64(0)

	for {
		select {
		case <-reqCtx.Done():
			// Контекст отменён - выходим
			if totalRead > 0 {
				m.counter.AddDownload(totalRead)
			}
			return totalRead > 0

		case <-downloadTimeout.C:
			// Таймаут чтения - сохраняем что успели и выходим
			if totalRead > 0 {
				m.counter.AddDownload(totalRead)
			}
			return totalRead > 0

		default:
			// Читаем данные с таймаутом
			n, err := resp.Body.Read(buf)

			if n > 0 {
				totalRead += uint64(n)

				// Периодически обновляем счётчик (каждые 1MB)
				if totalRead%1048576 < uint64(n) {
					m.counter.AddDownload(totalRead)
					totalRead = 0
				}
			}

			if err != nil {
				if err == io.EOF {
					// Нормальное завершение
					if totalRead > 0 {
						m.counter.AddDownload(totalRead)
					}
					return true
				}

				// Ошибка чтения
				if totalRead > 0 {
					m.counter.AddDownload(totalRead)
				}
				return totalRead > 0
			}
		}
	}
}

// monitorHealth - мониторинг здоровья системы
func (m *NetLoadModuleOptimized) monitorHealth() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			active, stuck, requests, failed := m.loadBalancer.GetStats()
			deadWorkers := m.healthMonitor.CheckDeadWorkers()

			// Вычисляем процент успешных запросов
			var successRate float64
			if requests > 0 {
				successRate = float64(requests-failed) / float64(requests) * 100
			}

			core.LogInfo("🏥 ЗДОРОВЬЕ: Active=%d Stuck=%d Dead=%d Success=%.1f%% (Req=%d Fail=%d)",
				active, stuck, deadWorkers, successRate, requests, failed)

			// Предупреждение если много застрявших
			if stuck > active/3 {
				core.LogWarning("⚠️ МНОГО ЗАСТРЯВШИХ потоков: %d из %d", stuck, active)
			}

			// Предупреждение если много мёртвых
			if deadWorkers > m.httpThreads/4 {
				core.LogWarning("⚠️ МНОГО МЁРТВЫХ потоков: %d из %d", deadWorkers, m.httpThreads)
			}
		}
	}
}

// askParameters - запрос параметров (упрощённая версия)
func (m *NetLoadModuleOptimized) askParameters() {
	fmt.Println("╔════════════════════════════════════════════════╗")
	fmt.Println("║   ОПТИМИЗИРОВАННЫЙ РЕЖИМ НАГРУЗКИ              ║")
	fmt.Println("╚════════════════════════════════════════════════╝")

	fmt.Print("\n💥 Количество потоков (50-2000): ")
	fmt.Scanln(&m.totalThreads)
	if m.totalThreads < 50 {
		m.totalThreads = 50
	}
	if m.totalThreads > 2000 {
		m.totalThreads = 2000
	}

	m.httpThreads = m.totalThreads
	m.mode = "1"

	// 🔥 Разнообразные URL для распределения нагрузки
	m.urls = []string{
		"http://cachefly.cachefly.net/10gb.test",
		"http://ipv4.download.thinkbroadband.com/1GB.zip",
		"http://speedtest.tele2.net/1GB.zip",
		"http://proof.ovh.net/files/1Gb.dat",
		"http://ash.proof.ovh.net/files/1Gb.dat",
		"http://rbx.proof.ovh.net/files/1Gb.dat",
		"http://ipv4.download.thinkbroadband.com/512MB.zip",
		"http://speedtest.tele2.net/512MB.zip",
	}
}

// printHeader и остальные методы аналогичны оригиналу...
func (m *NetLoadModuleOptimized) printHeader() {
	fmt.Print("\033[?1049h")
	fmt.Print("\033[2J\033[H")
	fmt.Println("╔════════════════════════════════════════════════╗")
	fmt.Println("║     LINE - ОПТИМИЗИРОВАННАЯ НАГРУЗКА 🚀       ║")
	fmt.Println("╠════════════════════════════════════════════════╣")
	fmt.Printf("║  Целевых потоков: %-27d ║\n", m.totalThreads)
	fmt.Println("║  Умный балансировщик: ВКЛЮЧЁН                  ║")
	fmt.Println("║  Мониторинг здоровья: ВКЛЮЧЁН                  ║")
	fmt.Println("╠════════════════════════════════════════════════╣")
	fmt.Println("║  Нажмите Ctrl+C для остановки                  ║")
	fmt.Println("╚════════════════════════════════════════════════╝")
	fmt.Println()
}

// printStats - вывод статистики
func (m *NetLoadModuleOptimized) printStats() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	var lastDown, lastUp uint64
	lastTime := time.Now()
	statsCounter := 0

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

			active, stuck, requests, failed := m.loadBalancer.GetStats()
			deadWorkers := m.healthMonitor.CheckDeadWorkers()

			m.drawOptimizedProgressBar(downSpeed, upSpeed, down, up, active, stuck, int32(deadWorkers), int(duration.Seconds()), requests, failed)

			statsCounter++
			if statsCounter >= 20 {
				core.LogStats(down, up, downSpeed, upSpeed, active)
				statsCounter = 0
			}

			lastDown = down
			lastUp = up
			lastTime = now
		}
	}
}

// drawOptimizedProgressBar - улучшенная панель
func (m *NetLoadModuleOptimized) drawOptimizedProgressBar(downSpeed, upSpeed float64, downTotal, upTotal uint64, active, stuck, dead int32, seconds int, requests, failed uint64) {
	maxSpeed := 125.0 * 1024 * 1024

	downPercent := int((downSpeed / maxSpeed) * 50)
	upPercent := int((upSpeed / maxSpeed) * 50)

	if downPercent > 50 {
		downPercent = 50
	}
	if upPercent > 50 {
		upPercent = 50
	}

	downBar := m.createBar(downPercent, 50)
	upBar := m.createBar(upPercent, 50)

	var output string
	output += "\033[H\033[2J"

	// Панель управления
	var smartStatus string
	if m.smartOptimizer != nil {
		smartStatus = m.smartOptimizer.GetStatus()
	}

	if m.controlPanel != nil {
		output += m.controlPanel.DrawControlPanel(smartStatus) + "\n\n"
	}

	// Скорость
	output += "╔════════════════════════════════════════════════╗\n"
	output += fmt.Sprintf("║  ⬇️  Download: %-12s %-19s║\n", core.FormatSpeed(downSpeed), core.FormatBytes(downTotal))
	output += fmt.Sprintf("║  %s ║\n", downBar)
	output += "║                                                ║\n"
	output += fmt.Sprintf("║  ⬆️  Upload:   %-12s %-19s║\n", core.FormatSpeed(upSpeed), core.FormatBytes(upTotal))
	output += fmt.Sprintf("║  %s ║\n", upBar)
	output += "╠════════════════════════════════════════════════╣\n"

	// 🏥 ЗДОРОВЬЕ СИСТЕМЫ
	var successRate float64
	if requests > 0 {
		successRate = float64(requests-failed) / float64(requests) * 100
	}

	healthyWorkers := active - stuck - dead
	healthRatio := float64(healthyWorkers) / float64(m.httpThreads) * 100

	var healthStatus string
	if healthRatio > 80 {
		healthStatus = "✅ ОТЛИЧНО"
	} else if healthRatio > 60 {
		healthStatus = "✅ ХОРОШО"
	} else if healthRatio > 40 {
		healthStatus = "⚠️ СРЕДНЕ"
	} else {
		healthStatus = "🔴 ПЛОХО"
	}

	output += "║  🏥 ЗДОРОВЬЕ СИСТЕМЫ:                          ║\n"
	output += fmt.Sprintf("║     Active:%4d Stuck:%4d Dead:%4d        ║\n", active, stuck, dead)
	output += fmt.Sprintf("║     Healthy: %3.0f%% %s%-23s║\n", healthRatio, healthStatus, "")
	output += fmt.Sprintf("║     Requests: %6d Success: %5.1f%%          ║\n", requests, successRate)
	output += "╠════════════════════════════════════════════════╣\n"

	// Время
	output += fmt.Sprintf("║  ⏱️  Время: %02d:%02d:%02d                             ║\n",
		seconds/3600, (seconds%3600)/60, seconds%60)

	output += "╚════════════════════════════════════════════════╝\n"

	fmt.Print(output)
}

func (m *NetLoadModuleOptimized) createBar(filled, total int) string {
	bar := ""
	for i := 0; i < total; i++ {
		if i < filled {
			bar += "█"
		} else {
			bar += "░"
		}
	}
	return bar
}

func (m *NetLoadModuleOptimized) Name() string {
	return "NetLoadOptimized"
}

func (m *NetLoadModuleOptimized) Init() error {
	core.RegisterModule(m)
	return nil
}

func (m *NetLoadModuleOptimized) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
}

func init() {
	(&NetLoadModuleOptimized{}).Init()
}
