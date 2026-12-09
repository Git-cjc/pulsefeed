package migration

import (
	"errors"
	infraaccount "github.com/Git-cjc/pulsefeed/internal/infra/persistence/account"
	infraembedding "github.com/Git-cjc/pulsefeed/internal/infra/persistence/embedding"
	infraexposure "github.com/Git-cjc/pulsefeed/internal/infra/persistence/exposure"
	infrafeed "github.com/Git-cjc/pulsefeed/internal/infra/persistence/feed"
	infrainteraction "github.com/Git-cjc/pulsefeed/internal/infra/persistence/interaction"
	inframessage "github.com/Git-cjc/pulsefeed/internal/infra/persistence/message"
	infraoutbox "github.com/Git-cjc/pulsefeed/internal/infra/persistence/outbox"
	infraplayback "github.com/Git-cjc/pulsefeed/internal/infra/persistence/playback"
	infrarelation "github.com/Git-cjc/pulsefeed/internal/infra/persistence/relation"
	infravideo "github.com/Git-cjc/pulsefeed/internal/infra/persistence/video"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

func AutoMigrate(db *gorm.DB) error {
	if err := autoMigrateModels(db); err != nil {
		return err
	}
	if err := infravideo.EnsureStats(db); err != nil {
		return err
	}
	return infrafeed.EnsureTimelineIndex(db)
}

func autoMigrateModels(db *gorm.DB) error {
	var err error
	for attempt := 0; attempt < 4; attempt++ {
		err = db.AutoMigrate(
			&infraaccount.UserModel{},
			&infraembedding.VideoEmbeddingModel{},
			&infravideo.VideoModel{},
			&infravideo.VideoStatModel{},
			&infrafeed.InboxModel{},
			&infraexposure.ViewEventModel{},
			&infraexposure.ExposureModel{},
			&infrainteraction.ActionModel{},
			&infrainteraction.CommentModel{},
			&inframessage.MessageModel{},
			&infraplayback.ConfigModel{},
			&infraplayback.QoSLogModel{},
			&infrarelation.FollowModel{},
			&infrarelation.RelationStatModel{},
			&infraoutbox.EventModel{},
		)
		if err == nil {
			return nil
		}
		if !isConcurrentMigrationError(err) {
			return err
		}
		time.Sleep(time.Duration(attempt+1) * 150 * time.Millisecond)
	}
	return err
}

func isConcurrentMigrationError(err error) bool {
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	switch mysqlErr.Number {
	case 1050, 1060, 1061:
		return true
	default:
		return false
	}
}
