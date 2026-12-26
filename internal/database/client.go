package database

import "gorm.io/gorm"

type Client struct {
	db *gorm.DB
}

func NewClient(db *gorm.DB) *Client {
	return &Client{db: db}
}

type SyncRow struct {
	ID    int            `gorm:"primaryKey"`
	Props map[string]any `gorm:"type:json"`
}
