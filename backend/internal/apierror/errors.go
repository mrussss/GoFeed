package apierror

import (
	"errors"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

var (
	ErrUnauthorized = errors.New("unauthorized")
	ErrValidation   = errors.New("validation error")
)

type validationError string

func (err validationError) Error() string { return string(err) }
func (err validationError) Unwrap() error { return ErrValidation }

func Invalid(message string) error { return validationError(message) }

func ClassifyHTTPStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, ErrUnauthorized):
		return http.StatusUnauthorized
	case errors.Is(err, ErrValidation):
		return http.StatusBadRequest
	case errors.Is(err, gorm.ErrRecordNotFound):
		return http.StatusNotFound
	default:
		return http.StatusInternalServerError
	}
}

// Write 保留客户端错误与状态码，内部错误只在服务端记录诊断信息。
func Write(c *gin.Context, status int, err error) {
	switch status {
	case http.StatusInternalServerError:
		log.Printf("%s %s: %v", c.Request.Method, c.FullPath(), err)
		c.JSON(status, gin.H{"error": "internal server error"})
	case http.StatusNotFound:
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(status, gin.H{"error": "record not found"})
			return
		}
		fallthrough
	default:
		c.JSON(status, gin.H{"error": err.Error()})
	}
}
