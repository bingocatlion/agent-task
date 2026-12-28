package repo

import (
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type IssueImage = issuestore.Image

type issueImageRow struct {
	IssueID   string `gorm:"primaryKey;size:64"`
	ID        string `gorm:"primaryKey;size:32"`
	Name      string `gorm:"size:255"`
	MediaType string `gorm:"size:32"`
	Data      []byte `gorm:"type:mediumblob"`
	Position  int
}

func (issueImageRow) TableName() string { return "issue_images" }

func (r *IssuesRepo) IssueImages(issueID string) ([]IssueImage, error) {
	var images []IssueImage
	err := r.DB.Model(&issueImageRow{}).Select("id", "name").Where("issue_id = ?", issueID).Order("position").Find(&images).Error
	return images, err
}

func (r *IssuesRepo) IssueImage(issueID, imageID string) (IssueImage, error) {
	var row issueImageRow
	err := r.DB.Where("issue_id = ? AND id = ?", issueID, imageID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return IssueImage{}, issuestore.ErrImageNotFound
	}
	return IssueImage{ID: row.ID, Name: row.Name, MediaType: row.MediaType, Data: row.Data}, err
}

func (r *IssuesRepo) CreateIssueWithImages(issue domain.Issue, images []IssueImage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	issue, previous, err := r.prepareIssueWrite(issue, false, false)
	if err != nil {
		return err
	}
	if previous.exists {
		return gorm.ErrDuplicatedKey
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if err := r.writeIssueInScope(tx, issue, previous); err != nil {
			return err
		}
		for position, image := range images {
			row := issueImageRow{IssueID: issue.ID, ID: image.ID, Name: image.Name,
				MediaType: image.MediaType, Data: image.Data, Position: position}
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
		}
		return nil
	}, r.admissionTxOptions()...)
}

// PutIssueWithCopiedImages saves the tracker issue before its local predecessor
// is removed. If the predecessor has execution history, both issues keep their images.
func (r *IssuesRepo) PutIssueWithCopiedImages(issue domain.Issue, previousID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	issue, previous, err := r.prepareIssueWrite(issue, false, false)
	if err != nil {
		return err
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if err := r.writeIssueInScope(tx, issue, previous); err != nil {
			return err
		}
		return copyIssueImages(tx, previousID, issue.ID)
	}, r.admissionTxOptions()...)
}

func copyIssueImages(tx *gorm.DB, previousID, issueID string) error {
	var images []issueImageRow
	if err := tx.Where("issue_id = ?", previousID).Find(&images).Error; err != nil {
		return err
	}
	for _, image := range images {
		image.IssueID = issueID
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&image).Error; err != nil {
			return err
		}
	}
	return nil
}
