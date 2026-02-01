package modules

import (
	"context"
	"fmt"
	"line/core"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

type TorrentClientModule struct {
	client          *torrent.Client
	torrents        []*torrent.Torrent
	counter         *core.TrafficCounter
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	activeConns     atomic.Int32
	activePeers     atomic.Int32
	downloadPath    string
	maxUploadRate   atomic.Int64
	maxDownloadRate atomic.Int64
	torrentFiles    []string    // Пути к .torrent файлам
	rotationEnabled atomic.Bool // Включена ли ротация
}

func (m *TorrentClientModule) Name() string {
	return "TorrentClient"
}

func (m *TorrentClientModule) Init() error {
	// НЕ регистрируем автоматически
	return nil
}

func (m *TorrentClientModule) Execute() error {
	return nil
}

func (m *TorrentClientModule) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
	if m.client != nil {
		for _, t := range m.torrents {
			t.Drop()
		}
		m.client.Close()
	}
}

// Start запускает torrent клиент
func (m *TorrentClientModule) Start(counter *core.TrafficCounter, ctx context.Context) error {
	m.counter = counter
	m.ctx = ctx

	// Постоянная папка, но файлы будут удаляться автоматически
	homeDir, err := os.UserHomeDir()
	if err != nil {
		homeDir = "."
	}
	m.downloadPath = filepath.Join(homeDir, ".line-torrents-temp")

	// Начальные лимиты (минимальные)
	m.maxUploadRate.Store(1 * 1024)   // 1 KB/s
	m.maxDownloadRate.Store(5 * 1024) // 5 KB/s

	os.MkdirAll(m.downloadPath, 0755)

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = m.downloadPath
	cfg.Seed = true
	cfg.DisableIPv6 = true
	cfg.NoDefaultPortForwarding = false
	cfg.ListenPort = 0 // Автоматический выбор свободного порта
	cfg.EstablishedConnsPerTorrent = 1
	cfg.HalfOpenConnsPerTorrent = 1
	cfg.TorrentPeersHighWater = 1
	cfg.TorrentPeersLowWater = 1
	cfg.Debug = false

	var err2 error
	m.client, err2 = torrent.NewClient(cfg)
	if err2 != nil {
		return fmt.Errorf("не удалось создать torrent клиент: %w", err2)
	}

	core.LogInfo("Torrent клиент: минимальная нагрузка (1 conn, U:1KB/s D:5KB/s)")
	fmt.Printf("🌍 Torrent клиент запущен (минимальная нагрузка)\n")
	fmt.Printf("📂 Путь загрузки: %s\n", m.downloadPath)

	go m.monitorStats()

	return nil
}

// AddTorrentFile добавляет .torrent файл
func (m *TorrentClientModule) AddTorrentFile(filePath string) error {
	metaInfo, err := metainfo.LoadFromFile(filePath)
	if err != nil {
		return fmt.Errorf("не удалось загрузить .torrent файл: %w", err)
	}

	t, err := m.client.AddTorrent(metaInfo)
	if err != nil {
		return fmt.Errorf("не удалось добавить торрент: %w", err)
	}

	m.torrents = append(m.torrents, t)

	// Запуск загрузки
	t.DownloadAll()

	fmt.Printf("✅ Добавлен торрент: %s\n", t.Name())
	fmt.Printf("   Размер: %s\n", core.FormatBytes(uint64(t.Length())))

	return nil
}

// AddMagnet добавляет magnet ссылку
func (m *TorrentClientModule) AddMagnet(magnetURI string) error {
	t, err := m.client.AddMagnet(magnetURI)
	if err != nil {
		return fmt.Errorf("не удалось добавить magnet: %w", err)
	}

	m.torrents = append(m.torrents, t)

	// Ожидание получения метаданных
	fmt.Printf("⏳ Получение информации о торренте...\n")
	<-t.GotInfo()

	// Запуск загрузки
	t.DownloadAll()

	fmt.Printf("✅ Добавлен торрент: %s\n", t.Name())
	fmt.Printf("   Размер: %s\n", core.FormatBytes(uint64(t.Length())))

	return nil
}

// AddPopularTorrents добавляет популярные легальные торренты
func (m *TorrentClientModule) AddPopularTorrents() error {
	// Получаем путь к исполняемому файлу
	exePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("не удалось получить путь к программе: %w", err)
	}

	// Папка torrents рядом с программой
	projectDir := filepath.Dir(exePath)
	torrentsDir := filepath.Join(projectDir, "torrents")

	fmt.Printf("\n📁 Поиск .torrent файлов в: %s\n", torrentsDir)

	// Проверяем существование папки
	if _, err := os.Stat(torrentsDir); os.IsNotExist(err) {
		return fmt.Errorf("папка %s не найдена. Создайте её и положите туда .torrent файлы", torrentsDir)
	}

	// Читаем все .torrent файлы
	files, err := os.ReadDir(torrentsDir)
	if err != nil {
		return fmt.Errorf("ошибка чтения папки: %w", err)
	}

	addedCount := 0
	for _, file := range files {
		if file.IsDir() {
			continue
		}

		// Проверяем расширение
		if filepath.Ext(file.Name()) != ".torrent" {
			continue
		}

		filePath := filepath.Join(torrentsDir, file.Name())
		fmt.Printf("\n📄 Загрузка: %s\n", file.Name())

		// Загружаем .torrent файл
		metaInfo, err := metainfo.LoadFromFile(filePath)
		if err != nil {
			fmt.Printf("❌ Ошибка загрузки %s: %v\n", file.Name(), err)
			core.LogError("Ошибка загрузки %s: %v", file.Name(), err)
			continue
		}

		// Добавляем торрент
		t, err := m.client.AddTorrent(metaInfo)
		if err != nil {
			fmt.Printf("❌ Ошибка добавления %s: %v\n", file.Name(), err)
			core.LogError("Ошибка добавления %s: %v", file.Name(), err)
			continue
		}

		m.torrents = append(m.torrents, t)
		m.torrentFiles = append(m.torrentFiles, filePath) // Сохраняем путь

		fmt.Printf("✅ Добавлен: %s\n", t.Name())
		fmt.Printf("   Размер: %s\n", core.FormatBytes(uint64(t.Length())))
		core.LogInfo("Торрент загружен: %s (%s)", t.Name(), core.FormatBytes(uint64(t.Length())))

		// Запускаем загрузку
		t.DownloadAll()
		addedCount++
	}

	if addedCount == 0 {
		return fmt.Errorf("не найдено .torrent файлов в папке %s", torrentsDir)
	}

	fmt.Printf("\n✅ Загружено торрентов: %d\n", addedCount)

	// Включаем автоматическую ротацию
	m.EnableRotation()
	fmt.Printf("🔄 Ротация торрентов включена (автоудаление после завершения)\n")

	return nil
}

// LogTorrentStatus логирует подробное состояние торрента
func (m *TorrentClientModule) LogTorrentStatus() {
	for i, t := range m.torrents {
		stats := t.Stats()

		// Проверка состояния
		hasInfo := t.Info() != nil
		activePeers := len(t.PeerConns())

		core.LogInfo("T%d: HasInfo=%v ActivePeers=%d BytesRead=%d BytesWritten=%d",
			i+1,
			hasInfo,
			activePeers,
			stats.BytesReadData.Int64(),
			stats.BytesWrittenData.Int64())

		// Если нет метаданных - проблема
		if !hasInfo {
			core.LogWarning("T%d: НЕТ МЕТАДАННЫХ - ожидание info от пиров", i+1)
		}

		// Если нет пиров - проблема
		if activePeers == 0 {
			core.LogWarning("T%d: НЕТ АКТИВНЫХ ПИРОВ - поиск продолжается", i+1)
		}

		// Если есть метаданные но нет скачивания
		if hasInfo && stats.BytesReadData.Int64() == 0 && activePeers > 0 {
			core.LogWarning("T%d: Есть метаданные и пиры (%d), но не качает!", i+1, activePeers)
		}

		// Успешная загрузка
		if stats.BytesReadData.Int64() > 0 {
			core.LogInfo("T%d: АКТИВНАЯ ЗАГРУЗКА - Downloaded:%s Uploaded:%s",
				i+1,
				core.FormatBytes(uint64(stats.BytesReadData.Int64())),
				core.FormatBytes(uint64(stats.BytesWrittenData.Int64())))
		}
	}
}

// GetDetailedStats возвращает детальную статистику для логов
func (m *TorrentClientModule) GetDetailedStats() string {
	var details string
	for i, t := range m.torrents {
		stats := t.Stats()
		details += fmt.Sprintf("T%d[Name:%s Peers:%d Down:%s Up:%s] ",
			i+1,
			t.Name(),
			len(t.PeerConns()),
			core.FormatBytes(uint64(stats.BytesReadData.Int64())),
			core.FormatBytes(uint64(stats.BytesWrittenData.Int64())))
	}
	return details
}

// monitorStats мониторит статистику
func (m *TorrentClientModule) monitorStats() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	// Массивы для хранения предыдущих значений каждого торрента
	lastDownloads := make(map[*torrent.Torrent]int64)
	lastUploads := make(map[*torrent.Torrent]int64)

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			var totalPeers, activeConns int
			var totalDiffDown, totalDiffUp uint64

			for _, t := range m.torrents {
				stats := t.Stats()
				currentDown := stats.BytesReadData.Int64()
				currentUp := stats.BytesWrittenData.Int64()

				// Получаем предыдущие значения для этого торрента
				prevDown, exists := lastDownloads[t]
				if !exists {
					prevDown = 0
				}
				prevUp, exists := lastUploads[t]
				if !exists {
					prevUp = 0
				}

				// Вычисляем разницу
				diffDown := currentDown - prevDown
				diffUp := currentUp - prevUp

				if diffDown > 0 {
					totalDiffDown += uint64(diffDown)
				}
				if diffUp > 0 {
					totalDiffUp += uint64(diffUp)
				}

				// Сохраняем текущие значения
				lastDownloads[t] = currentDown
				lastUploads[t] = currentUp

				peers := t.PeerConns()
				totalPeers += len(peers)
				activeConns += len(peers)
			}

			// ✅ КРИТИЧНО: Обновляем счётчик!
			if totalDiffDown > 0 {
				m.counter.AddDownload(totalDiffDown)
			}
			if totalDiffUp > 0 {
				m.counter.AddUpload(totalDiffUp)
			}

			m.activeConns.Store(int32(activeConns))
			m.activePeers.Store(int32(totalPeers))
		}
	}
}

// Wait ожидает завершения
func (m *TorrentClientModule) Wait() {
	m.wg.Wait()
}

// GetStats возвращает статистику
func (m *TorrentClientModule) GetStats() (peers, conns int32, progress float64) {
	peers = m.activePeers.Load()
	conns = m.activeConns.Load()

	// Вычисление общего прогресса
	if len(m.torrents) == 0 {
		return
	}

	var totalBytes, completedBytes int64
	for _, t := range m.torrents {
		totalBytes += t.Length()
		completedBytes += t.BytesCompleted()
	}

	if totalBytes > 0 {
		progress = float64(completedBytes) / float64(totalBytes) * 100
	}

	return
}

// GetTorrentsInfo возвращает информацию о торрентах
func (m *TorrentClientModule) GetTorrentsInfo() []string {
	var info []string
	for _, t := range m.torrents {
		status := "Загрузка"
		if t.BytesCompleted() == t.Length() {
			status = "Раздача"
		}

		info = append(info, fmt.Sprintf("%s - %s (%d peers)",
			t.Name(),
			status,
			len(t.PeerConns()),
		))
	}
	return info
}

// AdjustLimits регулирует лимиты скорости
func (m *TorrentClientModule) AdjustLimits(threads int32) {
	// Рассчитываем лимиты на основе количества "потоков"
	uploadRate := int64(threads) * 100 * 1024   // 100 KB/s на поток
	downloadRate := int64(threads) * 200 * 1024 // 200 KB/s на поток

	m.maxUploadRate.Store(uploadRate)
	m.maxDownloadRate.Store(downloadRate)

	core.LogInfo("Torrent: потоки=%d U:%s D:%s",
		threads,
		core.FormatSpeed(float64(uploadRate)),
		core.FormatSpeed(float64(downloadRate)))
}

// EnableRotation включает автоматическую ротацию торрентов
func (m *TorrentClientModule) EnableRotation() {
	m.rotationEnabled.Store(true)
	go m.torrentRotationLoop()
}

// torrentRotationLoop следит за завершенными торрентами и перезапускает их
func (m *TorrentClientModule) torrentRotationLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			if !m.rotationEnabled.Load() {
				continue
			}

			for i, t := range m.torrents {
				// Проверяем, завершен ли торрент
				if t.BytesCompleted() >= t.Length() && t.Length() > 0 {
					core.LogInfo("🔄 Торрент завершен: %s (%.2f GB) - удаление и перезапуск",
						t.Name(),
						float64(t.Length())/(1024*1024*1024))

					// Удаляем файлы торрента
					m.deleteTorrentData(t)

					// Сбрасываем прогресс
					t.Drop()

					// Перезапускаем торрент заново
					if i < len(m.torrentFiles) {
						m.reloadTorrent(m.torrentFiles[i], i)
					}
				}
			}
		}
	}
}

// deleteTorrentData удаляет файлы торрента с диска
func (m *TorrentClientModule) deleteTorrentData(t *torrent.Torrent) {
	info := t.Info()
	if info == nil {
		return
	}

	// Удаляем все файлы торрента
	for _, file := range info.Files {
		// Объединяем путь правильно
		pathParts := []string{m.downloadPath, t.Name()}
		pathParts = append(pathParts, file.Path...)
		filePath := filepath.Join(pathParts...)

		if err := os.Remove(filePath); err == nil {
			core.LogInfo("🗑️ Удален файл: %s", filePath)
		}
	}

	// Удаляем папку торрента
	torrentDir := filepath.Join(m.downloadPath, t.Name())
	os.RemoveAll(torrentDir)

	core.LogInfo("🗑️ Удалена папка: %s", torrentDir)
}

// reloadTorrent перезагружает торрент из файла
func (m *TorrentClientModule) reloadTorrent(filePath string, index int) {
	metaInfo, err := metainfo.LoadFromFile(filePath)
	if err != nil {
		core.LogError("Ошибка перезагрузки торрента %s: %v", filePath, err)
		return
	}

	t, err := m.client.AddTorrent(metaInfo)
	if err != nil {
		core.LogError("Ошибка добавления торрента %s: %v", filePath, err)
		return
	}

	if index < len(m.torrents) {
		m.torrents[index] = t
	}

	t.DownloadAll()
	core.LogInfo("✅ Торрент перезапущен: %s", t.Name())
}
