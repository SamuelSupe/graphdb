package config

import (
	"os"

	"github.com/SamuelSupe/graphdb/v2/internal/backupstore"
)

func loadBackupConfig() (backupstore.Config, error) {
	cfg := backupstore.Config{
		Bucket:          os.Getenv("GRAPHDB_BACKUP_S3_BUCKET"),
		Prefix:          os.Getenv("GRAPHDB_BACKUP_S3_PREFIX"),
		Endpoint:        os.Getenv("GRAPHDB_BACKUP_S3_ENDPOINT"),
		Region:          os.Getenv("GRAPHDB_BACKUP_S3_REGION"),
		AccessKeyID:     os.Getenv("GRAPHDB_BACKUP_S3_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("GRAPHDB_BACKUP_S3_SECRET_ACCESS_KEY"),
		SessionToken:    os.Getenv("GRAPHDB_BACKUP_S3_SESSION_TOKEN"),
	}
	if err := loadBoolEnv("GRAPHDB_BACKUP_S3_PATH_STYLE", &cfg.PathStyle); err != nil {
		return backupstore.Config{}, err
	}
	if err := loadBytesEnv("GRAPHDB_BACKUP_S3_PART_SIZE", &cfg.PartSize); err != nil {
		return backupstore.Config{}, err
	}
	if err := loadIntEnv("GRAPHDB_BACKUP_S3_CONCURRENCY", &cfg.Concurrency); err != nil {
		return backupstore.Config{}, err
	}
	if err := loadDurationEnv("GRAPHDB_BACKUP_S3_CLEANUP_TIMEOUT", &cfg.CleanupTimeout); err != nil {
		return backupstore.Config{}, err
	}
	if err := loadDurationEnv("GRAPHDB_BACKUP_S3_HTTP_TIMEOUT", &cfg.HTTPTimeout); err != nil {
		return backupstore.Config{}, err
	}
	return cfg, cfg.Validate()
}
