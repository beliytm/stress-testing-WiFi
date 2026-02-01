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

type NetLoadModule struct {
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
	activeConns  atomic.Int32

	udpModule      *UDPFloodModule
	wsModule       *WebSocketModule
	controlPanel   *ControlPanel
	smartOptimizer *SmartOptimizer // 🧠 Умный оптимизатор
}

func (m *NetLoadModule) Name() string {
	return "NetLoad"
}

func (m *NetLoadModule) Init() error {
	core.RegisterModule(m)
	return nil
}

func (m *NetLoadModule) Execute() error {
	core.LogInfo("NetLoad модуль запущен")

	m.askParameters()

	if m.mode == "torrent" {
		core.LogInfo("Выбран режим: Torrent")
		return nil
	}

	core.LogInfo("Выбран режим: %s, потоков: %d", m.getModeDescription(), m.totalThreads)

	m.counter = core.NewTrafficCounter()
	m.ctx, m.cancel = context.WithCancel(context.Background())
	defer m.cancel()

	m.controlPanel = NewControlPanel(m.totalThreads)

	// 🧠 Создание умного оптимизатора
	m.smartOptimizer = NewSmartOptimizer(m.controlPanel, int32(m.totalThreads))

	// Запуск слушателя клавиш с поддержкой умного режима
	m.controlPanel.StartKeyboardListener(m.smartOptimizer)

	m.printHeader()

	// 🔥 АГРЕССИВНЫЙ старт - добавляем потоки быстрее
	go m.aggressiveStart()

	go m.printStats()

	<-m.ctx.Done()

	return nil
}

func (m *NetLoadModule) Stop() {
	if m.cancel != nil {
		m.cancel()
		if m.udpModule != nil {
			m.udpModule.Stop()
		}
		if m.wsModule != nil {
			m.wsModule.Stop()
		}
	}
}

func (m *NetLoadModule) askParameters() {
	fmt.Println("╔════════════════════════════════════════════════╗")
	fmt.Println("║   НАСТРОЙКА МАКСИМАЛЬНОЙ НАГРУЗКИ              ║")
	fmt.Println("╚════════════════════════════════════════════════╝")

	fmt.Println("\n🎯 Выберите режим работы:")
	fmt.Println("   1 = HTTP 🔥 МАКСИМУМ (рекомендуется)")
	fmt.Println("   2 = UDP Flood")
	fmt.Println("   3 = WebSocket")
	fmt.Println("   4 = HTTP + UDP")
	fmt.Println("   5 = ВСЕ (HTTP + UDP + WebSocket)")
	fmt.Print("\nВыбор (1-5): ")

	var choice string
	fmt.Scanln(&choice)
	m.mode = choice

	fmt.Print("\n💥 Количество потоков (10-2000, рекомендуется 200-500): ")
	fmt.Scanln(&m.totalThreads)
	if m.totalThreads < 10 {
		m.totalThreads = 10
	}
	if m.totalThreads > 2000 {
		m.totalThreads = 2000
	}

	m.distributeThreads()

	// 🔥 БОЛЬШЕ URL для максимальной нагрузки
	m.urls = []string{
		"http://cachefly.cachefly.net/10gb.test",
		"http://cachefly.cachefly.net/10gb.test", // Дубль для большей нагрузки
		"http://cachefly.cachefly.net/1gb.test",
		"http://ipv4.download.thinkbroadband.com/1GB.zip",
		"http://ipv4.download.thinkbroadband.com/1GB.zip",
		"http://speedtest.tele2.net/1GB.zip",
		"http://speedtest.tele2.net/1GB.zip",
		"http://proof.ovh.net/files/1Gb.dat",
		"http://proof.ovh.net/files/1Gb.dat",
		"http://ipv4.download.thinkbroadband.com/512MB.zip",
		"http://speedtest.tele2.net/512MB.zip",
		"http://proof.ovh.net/files/100Mb.dat",
	}
}

func (m *NetLoadModule) distributeThreads() {
	switch m.mode {
	case "1":
		m.httpThreads = m.totalThreads
		m.udpThreads = 0
		m.wsThreads = 0
	case "2":
		m.httpThreads = 0
		m.udpThreads = m.totalThreads
		m.wsThreads = 0
	case "3":
		m.httpThreads = 0
		m.udpThreads = 0
		m.wsThreads = m.totalThreads
	case "4":
		m.httpThreads = m.totalThreads / 2
		m.udpThreads = m.totalThreads - m.httpThreads
		m.wsThreads = 0
	case "5":
		m.httpThreads = (m.totalThreads * 40) / 100
		m.udpThreads = (m.totalThreads * 40) / 100
		m.wsThreads = m.totalThreads - m.httpThreads - m.udpThreads
	default:
		m.httpThreads = m.totalThreads
		m.udpThreads = 0
		m.wsThreads = 0
	}
}

// 🔥 АГРЕССИВНЫЙ старт - добавляем потоки пачками
func (m *NetLoadModule) aggressiveStart() {
	targetHTTP := m.httpThreads
	targetUDP := m.udpThreads
	targetWS := m.wsThreads

	m.httpThreads = 0
	m.udpThreads = 0
	m.wsThreads = 0

	// Начинаем с минимума
	if targetHTTP > 0 {
		m.httpThreads = 10
	}
	if targetUDP > 0 {
		m.udpThreads = 10
	}
	if targetWS > 0 {
		m.wsThreads = 10
	}

	core.LogInfo("Агрессивный старт: → %d потоков", targetHTTP+targetUDP+targetWS)

	// Запуск начальных потоков
	if m.httpThreads > 0 {
		for i := 0; i < m.httpThreads; i++ {
			m.wg.Add(1)
			go m.httpWorkerAggressive(i)
		}
	}

	if m.udpThreads > 0 {
		m.udpModule = &UDPFloodModule{}
		m.udpModule.Start(m.udpThreads, m.counter, m.ctx)
	}

	if m.wsThreads > 0 {
		m.wsModule = &WebSocketModule{}
		m.wsModule.Start(m.wsThreads, m.counter, m.ctx)
	}

	// 🔥 Быстрое увеличение - каждые 300ms добавляем 20 потоков
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()

	currentHTTP := m.httpThreads
	currentUDP := m.udpThreads
	currentWS := m.wsThreads

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			increased := false

			// HTTP потоки - добавляем пачками по 20
			if currentHTTP < targetHTTP {
				addHTTP := 20
				if currentHTTP+addHTTP > targetHTTP {
					addHTTP = targetHTTP - currentHTTP
				}

				for i := 0; i < addHTTP; i++ {
					m.wg.Add(1)
					go m.httpWorkerAggressive(currentHTTP + i)
				}

				currentHTTP += addHTTP
				m.httpThreads = currentHTTP
				increased = true
			}

			// UDP потоки
			if currentUDP < targetUDP && m.udpModule != nil {
				addUDP := 20
				if currentUDP+addUDP > targetUDP {
					addUDP = targetUDP - currentUDP
				}

				m.udpModule.Stop()
				currentUDP += addUDP
				m.udpThreads = currentUDP
				m.udpModule = &UDPFloodModule{}
				m.udpModule.Start(m.udpThreads, m.counter, m.ctx)
				increased = true
			}

			// WebSocket потоки
			if currentWS < targetWS && m.wsModule != nil {
				addWS := 20
				if currentWS+addWS > targetWS {
					addWS = targetWS - currentWS
				}

				m.wsModule.Stop()
				currentWS += addWS
				m.wsThreads = currentWS
				m.wsModule = &WebSocketModule{}
				m.wsModule.Start(m.wsThreads, m.counter, m.ctx)
				increased = true
			}

			if increased && m.controlPanel != nil {
				totalCurrent := currentHTTP + currentUDP + currentWS
				m.controlPanel.currentThreads.Store(int32(totalCurrent))
			}

			if currentHTTP >= targetHTTP && currentUDP >= targetUDP && currentWS >= targetWS {
				core.LogInfo("Агрессивный старт завершён! Потоков: %d", currentHTTP+currentUDP+currentWS)
				return
			}
		}
	}
}

// 🔥 АГРЕССИВНЫЙ HTTP worker - БЕЗ задержек, большие буферы
func (m *NetLoadModule) httpWorkerAggressive(id int) {
	defer m.wg.Done()

	urlIndex := id % len(m.urls)

	// 🔥 Оптимизированный HTTP клиент
	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:          200,
			MaxIdleConnsPerHost:   200,
			MaxConnsPerHost:       200,
			IdleConnTimeout:       120 * time.Second,
			DisableKeepAlives:     false,
			DisableCompression:    true, // Отключаем сжатие для скорости
			ResponseHeaderTimeout: 10 * time.Second,
		},
	}

	for {
		select {
		case <-m.ctx.Done():
			return
		default:
			if m.controlPanel != nil && m.controlPanel.IsPaused() {
				time.Sleep(500 * time.Millisecond)
				continue
			}

			m.activeConns.Add(1)
			m.downloadAggressive(client, m.urls[urlIndex])
			m.activeConns.Add(-1)
			urlIndex = (urlIndex + 1) % len(m.urls)

			// БЕЗ задержек между запросами!
		}
	}
}

// 🔥 АГРЕССИВНАЯ загрузка с большим буфером
func (m *NetLoadModule) downloadAggressive(client *http.Client, url string) {
	req, err := http.NewRequestWithContext(m.ctx, "GET", url, nil)
	if err != nil {
		return
	}

	resp, err := client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()

	// 🔥 ОГРОМНЫЙ буфер - 1MB вместо 128KB
	buf := make([]byte, 1024*1024)

	for {
		select {
		case <-m.ctx.Done():
			return
		default:
			n, err := resp.Body.Read(buf)
			if n > 0 {
				m.counter.AddDownload(uint64(n))
			}
			if err != nil {
				if err == io.EOF {
					return
				}
				return
			}
		}
	}
}

func (m *NetLoadModule) printHeader() {
	fmt.Print("\033[?1049h")
	fmt.Print("\033[2J\033[H")
	fmt.Println("╔════════════════════════════════════════════════╗")
	fmt.Println("║        LINE - МАКСИМАЛЬНАЯ НАГРУЗКА 🔥         ║")
	fmt.Println("╠════════════════════════════════════════════════╣")
	fmt.Printf("║  Режим: %-38s ║\n", m.getModeDescription())
	fmt.Printf("║  Всего потоков: %-30d ║\n", m.totalThreads)
	if m.httpThreads > 0 {
		fmt.Printf("║  🔴 HTTP:       %-30d ║\n", m.httpThreads)
	}
	if m.udpThreads > 0 {
		fmt.Printf("║  🔵 UDP:        %-30d ║\n", m.udpThreads)
	}
	if m.wsThreads > 0 {
		fmt.Printf("║  🟢 WebSocket:  %-30d ║\n", m.wsThreads)
	}
	fmt.Println("╠════════════════════════════════════════════════╣")
	fmt.Println("║  Нажмите Ctrl+C для остановки                  ║")
	fmt.Println("╚════════════════════════════════════════════════╝")
	fmt.Println()
}

func (m *NetLoadModule) getModeDescription() string {
	modes := map[string]string{
		"1": "HTTP МАКСИМУМ 🔥",
		"2": "UDP Flood",
		"3": "WebSocket Stream",
		"4": "HTTP + UDP (Hybrid)",
		"5": "ALL MODES",
	}
	if desc, ok := modes[m.mode]; ok {
		return desc
	}
	return "HTTP МАКСИМУМ"
}

func (m *NetLoadModule) printStats() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	var lastDown, lastUp uint64
	lastTime := time.Now()
	statsCounter := 0

	for {
		select {
		case <-m.ctx.Done():
			m.printFinalStats()
			return
		case <-ticker.C:
			down, up, duration := m.counter.GetStats()
			now := time.Now()
			elapsed := now.Sub(lastTime).Seconds()

			downSpeed := float64(down-lastDown) / elapsed
			upSpeed := float64(up-lastUp) / elapsed

			httpActive := m.activeConns.Load()
			var udpActive, wsActive int32
			var udpPackets uint64

			if m.udpModule != nil {
				udpPackets, udpActive = m.udpModule.GetStats()
			}
			if m.wsModule != nil {
				wsActive = m.wsModule.GetStats()
			}

			totalActive := httpActive + udpActive + wsActive

			effMonitor := core.GetGlobalEffMonitor()
			if effMonitor != nil && m.controlPanel != nil {
				currentThreads := m.controlPanel.GetCurrentThreads()
				effMonitor.UpdateThreads(currentThreads, uint64(downSpeed))
			}

			m.drawProgressBar(downSpeed, upSpeed, down, up, totalActive, int(duration.Seconds()), udpPackets)

			statsCounter++
			if statsCounter >= 20 {
				core.LogStats(down, up, downSpeed, upSpeed, totalActive)
				statsCounter = 0
			}

			lastDown = down
			lastUp = up
			lastTime = now
		}
	}
}

func (m *NetLoadModule) drawProgressBar(downSpeed, upSpeed float64, downTotal, upTotal uint64, active int32, seconds int, packets uint64) {
	maxSpeed := 125.0 * 1024 * 1024

	if m.controlPanel != nil {
		downLimit := m.controlPanel.GetDownloadLimit()
		upLimit := m.controlPanel.GetUploadLimit()

		if downLimit > 0 && uint64(downSpeed) > downLimit {
			downSpeed = float64(downLimit)
		}
		if upLimit > 0 && uint64(upSpeed) > upLimit {
			upSpeed = float64(upLimit)
		}
	}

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

	// 🧠 Получаем статус умного оптимизатора
	var smartStatus string
	if m.smartOptimizer != nil {
		smartStatus = m.smartOptimizer.GetStatus()
	}

	if m.controlPanel != nil {
		output += m.controlPanel.DrawControlPanel(smartStatus) + "\n\n"
	}

	output += "╔════════════════════════════════════════════════╗\n"
	output += fmt.Sprintf("║  ⬇️  Download: %-12s %-19s║\n", core.FormatSpeed(downSpeed), core.FormatBytes(downTotal))
	output += fmt.Sprintf("║  %s ║\n", downBar)
	output += "║                                                ║\n"
	output += fmt.Sprintf("║  ⬆️  Upload:   %-12s %-19s║\n", core.FormatSpeed(upSpeed), core.FormatBytes(upTotal))
	output += fmt.Sprintf("║  %s ║\n", upBar)
	output += "╠════════════════════════════════════════════════╣\n"

	netMonitor := core.GetGlobalNetMonitor()
	if netMonitor != nil {
		netDown, netUp := netMonitor.GetCurrentSpeed()
		output += "║  🌐 Реальная сеть:                             ║\n"
		output += fmt.Sprintf("║     ⬇️  %-12s  ⬆️  %-12s           ║\n",
			core.FormatSpeed(float64(netDown)),
			core.FormatSpeed(float64(netUp)))

		diff := "норма"
		if netDown > 0 && downSpeed > 0 {
			percent := (downSpeed / float64(netDown)) * 100
			if percent > 80 {
				diff = "📈 программа нагружает сеть"
			} else if percent < 20 {
				diff = "📉 другие приложения тоже качают"
			}
		}
		output += fmt.Sprintf("║     Статус: %-34s ║\n", diff)
	}
	output += "╠════════════════════════════════════════════════╣\n"

	effMonitor := core.GetGlobalEffMonitor()
	if effMonitor != nil && m.controlPanel != nil {
		currentThreads := m.controlPanel.GetCurrentThreads()
		efficiency := effMonitor.GetEfficiency(currentThreads, uint64(downSpeed))

		var maxSpeed uint64
		if netMonitor != nil {
			netDown, _ := netMonitor.GetCurrentSpeed()
			maxSpeed = netDown
			if maxSpeed < uint64(downSpeed) {
				maxSpeed = uint64(downSpeed)
			}
		} else {
			maxSpeed = uint64(downSpeed)
		}

		usage := effMonitor.GetNetworkUsage(uint64(downSpeed), maxSpeed)

		status := effMonitor.GetStatus()
		recommendation := effMonitor.GetRecommendation()

		output += "║  ⚡ ЭФФЕКТИВНОСТЬ ПОТОКОВ:                     ║\n"
		output += fmt.Sprintf("║     На 1 поток: %-12s %-18s║\n",
			core.FormatSpeed(float64(efficiency)), status)
		output += fmt.Sprintf("║     Использование сети: %d%%%-21s║\n", usage, "")
		output += fmt.Sprintf("║     Статус: %-37s ║\n", recommendation)
		output += "╠════════════════════════════════════════════════╣\n"
	}
	output += "║                                                ║\n"

	if m.controlPanel != nil {
		currentThreads := m.controlPanel.GetCurrentThreads()
		output += fmt.Sprintf("║  🔌 Active: %-4d (управление: %d)  ⏱️ %02d:%02d:%02d ║\n",
			active, currentThreads, seconds/3600, (seconds%3600)/60, seconds%60)
	} else {
		output += fmt.Sprintf("║  🔌 Active: %-4d  |  ⏱️  Time: %02d:%02d:%02d      ║\n",
			active, seconds/3600, (seconds%3600)/60, seconds%60)
	}

	if packets > 0 {
		output += fmt.Sprintf("║  📦 UDP Packets: %-30d ║\n", packets)
	} else {
		output += "║                                                ║\n"
	}

	if m.controlPanel != nil && m.controlPanel.IsPaused() {
		output += "║  ⏸️  ═══════════ ПАУЗА ═══════════            ║\n"
	}

	output += "╚════════════════════════════════════════════════╝\n"

	fmt.Print(output)
}

func (m *NetLoadModule) createBar(filled, total int) string {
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

func (m *NetLoadModule) printFinalStats() {
	down, up, duration := m.counter.GetStats()

	avgDownSpeed := float64(down) / duration.Seconds()
	avgUpSpeed := float64(up) / duration.Seconds()
	totalTraffic := down + up

	var udpPackets uint64
	if m.udpModule != nil {
		udpPackets, _ = m.udpModule.GetStats()
	}

	fmt.Print("\033[2J\033[H")
	fmt.Println("╔════════════════════════════════════════════════╗")
	fmt.Println("║          ФИНАЛЬНАЯ СТАТИСТИКА                  ║")
	fmt.Println("╠════════════════════════════════════════════════╣")
	fmt.Printf("║  📥 Скачано:     %-28s ║\n", core.FormatBytes(down))
	fmt.Printf("║     Средняя:     %-28s ║\n", core.FormatSpeed(avgDownSpeed))
	fmt.Println("║                                                ║")
	fmt.Printf("║  📤 Отправлено:  %-28s ║\n", core.FormatBytes(up))
	fmt.Printf("║     Средняя:     %-28s ║\n", core.FormatSpeed(avgUpSpeed))
	fmt.Println("║                                                ║")
	fmt.Printf("║  💾 Всего:       %-28s ║\n", core.FormatBytes(totalTraffic))

	if udpPackets > 0 {
		fmt.Printf("║  📦 UDP пакетов: %-28d ║\n", udpPackets)
	}

	fmt.Printf("║  ⏱️  Время:       %-27.1f с ║\n", duration.Seconds())
	fmt.Println("╚════════════════════════════════════════════════╝")

	fmt.Print("\033[?1049l")
}

func init() {
	(&NetLoadModule{}).Init()
}
