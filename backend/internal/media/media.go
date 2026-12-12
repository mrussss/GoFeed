package media

import (
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// 校验文件签名，避免仅靠客户端文件名判断媒体类型。
func Valid(file string) bool {
	f, err := os.Open(file)
	if err != nil {
		return false
	}
	defer f.Close()
	var header [512]byte
	n, err := f.Read(header[:])
	if err != nil {
		return false
	}
	mime := http.DetectContentType(header[:n])
	switch filepath.Ext(file) {
	case ".mp4":
		return mime == "video/mp4"
	case ".jpeg", ".jpg":
		return mime == "image/jpeg"
	case ".png":
		return mime == "image/png"
	case ".webp":
		return mime == "image/webp"
	}
	return false
}

// 只允许本账户目录下由上传接口生成的同源路径。
func Owned(url, kind string, id uint) bool {
	if path.Clean(url) != url || strings.ContainsAny(url, "\\%?#\x00") || !strings.HasPrefix(url, fmt.Sprintf("/static/%s/%d/", kind, id)) {
		return false
	}
	if (kind == "videos") != (path.Ext(url) == ".mp4") {
		return false
	}
	return Valid(filepath.Join(".run", "uploads", strings.TrimPrefix(url, "/static/")))
}
