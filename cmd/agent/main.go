package main

import (
	"os"

	"go.uber.org/zap"

	"github.com/OpenMind/OM1-OTA/internal/agent"
	"github.com/OpenMind/OM1-OTA/internal/config"
	"github.com/OpenMind/OM1-OTA/internal/logging"
	"github.com/OpenMind/OM1-OTA/internal/ota"
)

func main() {
	logger := logging.Init()
	defer func() { _ = logger.Sync() }()

	serverURL := config.GetEnv("OTA_AGENT_SERVER_URL", "wss://api.openmind.com/api/core/ota/agent")
	dockerStatusURL := config.GetEnv("DOCKER_STATUS_URL", "https://api.openmind.com/api/core/ota/agent/docker")
	ecrCredentialsURL := config.GetEnv("ECR_CREDENTIALS_URL", "https://api.openmind.com/api/core/ota/ecr/credentials")
	queueFile := config.GetEnv("OTA_AGENT_QUEUE_FILE", ".ota/agent_queue.json")
	configSyncURL := config.GetEnv("CONFIG_SYNC_URL", "https://api.openmind.com/api/core/ota/config/manifest")
	configDir := config.GetEnv("OM1_CONFIG_DIR", "/home/openmind/om1/om1/config")
	autoUpdateURL := config.GetEnv("AUTO_UPDATE_URL", "https://api.openmind.com/api/core/ota/auto_update")
	autoUpdateFile := config.GetEnv("OTA_AGENT_AUTO_UPDATE_FILE", ".ota/auto_update.json")
	versionsURL := config.GetEnv("OTA_VERSIONS_URL", "https://assets.openmind.com/ota/checksums.json")
	chargingStatusURL := config.GetEnv("CHARGING_STATUS_URL", "http://localhost:5000/charging/status")
	apiKey := os.Getenv("OM_API_KEY")
	apiKeyID := os.Getenv("OM_API_KEY_ID")

	if apiKey == "" || apiKeyID == "" {
		zap.S().Errorw("OM_API_KEY and OM_API_KEY_ID environment variables must be set")
		os.Exit(1)
	}

	base, err := ota.New(ota.Options{
		ServerURL:         serverURL,
		APIKey:            apiKey,
		APIKeyID:          apiKeyID,
		ECRCredentialsURL: ecrCredentialsURL,
		QueueFile:         queueFile,
	})
	if err != nil {
		zap.S().Errorw("Failed to initialize OTA agent", "error", err)
		os.Exit(1)
	}

	a := agent.New(base, dockerStatusURL, apiKey, configSyncURL, configDir)

	a.EnableAutoUpdate(agent.AutoUpdateOptions{
		SettingsURL: autoUpdateURL,
		VersionsURL: versionsURL,
		ChargingURL: chargingStatusURL,
		StateFile:   autoUpdateFile,
	})

	base.Start()
	a.Start()

	select {}
}
