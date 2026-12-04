package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/kontinue-sh/kontinue/internal/config"
)

func projectedS3Credentials(path string) (aws.CredentialsProvider, error) {
	file, err := config.OpenProjectedFile(path, func(data []byte) (aws.Credentials, error) {
		var doc struct {
			AccessKeyID     string     `json:"AccessKeyId"`
			SecretAccessKey string     `json:"SecretAccessKey"`
			SessionToken    string     `json:"SessionToken"`
			Expiration      *time.Time `json:"Expiration"`
		}
		if err := json.Unmarshal(data, &doc); err != nil || strings.TrimSpace(doc.AccessKeyID) == "" || strings.TrimSpace(doc.SecretAccessKey) == "" {
			return aws.Credentials{}, errors.New("invalid CAS signing credentials file")
		}
		c := aws.Credentials{AccessKeyID: doc.AccessKeyID, SecretAccessKey: doc.SecretAccessKey, SessionToken: doc.SessionToken, Source: "CAS_S3_CREDENTIALS_FILE"}
		if doc.Expiration != nil {
			c.CanExpire, c.Expires = true, *doc.Expiration
		}
		return c, nil
	})
	if err != nil {
		return nil, err
	}
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		c, err := file.Get()
		if err != nil {
			return aws.Credentials{}, err
		}
		if c.Expired() {
			return aws.Credentials{}, errors.New("CAS signing credentials have expired")
		}
		return c, nil
	}), nil
}
