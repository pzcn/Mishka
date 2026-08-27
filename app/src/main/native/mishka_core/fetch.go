package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	P "path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	clashHttp "github.com/metacubex/mihomo/component/http"
	"github.com/metacubex/mihomo/config"
)

const fetchTimeout = 60 * time.Second

// provider 并发拉取上限，避免十几个源同时打爆远端或本地 mixed-port
const prefetchConcurrency = 5

// JSON-序列化后跨 JNI 边界回 Kotlin，字段必须与 [data.bridge.CoreFetchProgress] 对齐。
type FetchProgress struct {
	Action      string   `json:"action"`
	Args        []string `json:"args"`
	Progress    int      `json:"progress"`
	MaxProgress int      `json:"max"`
}

type FetchResult struct {
	Upload   int64  `json:"upload"`
	Download int64  `json:"download"`
	Total    int64  `json:"total"`
	Expire   int64  `json:"expire"`
	FileName string `json:"fileName"`
}

type providerCacheItem struct {
	key         string
	cacheKey    string
	cachePath   string
	runtimePath string
}

type providerCacheEntry struct {
	cacheKey    string
	runtimePath string
}

// 成功返回 JSON FetchResult 的 C.CString；失败返回 "error: ..."；NULL 表示参数非法。
// 调用方必须 mishkaFreeString 释放返回值。进度由 mishkaQueryProgress 轮询。
// userAgent 留空时退回 mishkaCoreInit 设置的全局默认 UA。
//
//export mishkaFetchAndValid
func mishkaFetchAndValid(
	cWorkDir *C.char,
	cProfileID *C.char,
	cURL *C.char,
	force C.int,
	cHttpProxy *C.char,
	cUserAgent *C.char,
	token C.int,
) *C.char {
	return guardString(func() string {
		workDir := C.GoString(cWorkDir)
		profileID := C.GoString(cProfileID)
		rawURL := C.GoString(cURL)
		httpProxy := C.GoString(cHttpProxy)
		userAgent := C.GoString(cUserAgent)

		ctx, cancel := context.WithCancel(context.Background())
		cancelRegistry.Store(int32(token), func() { cancel() })
		defer cancelRegistry.Delete(int32(token))
		defer progressStore.Delete(int32(token))

		result, err := runFetchAndValid(ctx, int32(token), workDir, profileID, rawURL, force != 0, httpProxy, userAgent)
		if err != nil {
			return "error: " + err.Error()
		}
		payload, _ := json.Marshal(result)
		return string(payload)
	})
}

func runFetchAndValid(
	ctx context.Context,
	token int32,
	workDir, profileID, rawURL string,
	force bool,
	httpProxy string,
	userAgent string,
) (*FetchResult, error) {
	if err := os.MkdirAll(workDir, 0700); err != nil {
		return nil, fmt.Errorf("create workDir: %w", err)
	}
	profileID = strings.TrimSpace(profileID)
	if profileID == "" || profileID == "." || profileID == ".." || strings.ContainsAny(profileID, `/\\`) {
		return nil, errors.New("invalid profile id")
	}
	profileRoot := P.Dir(workDir)
	providerCacheDir := P.Join(profileRoot, "provider-cache", profileID)
	previousDir := P.Join(profileRoot, "imported", profileID)
	if err := os.MkdirAll(providerCacheDir, 0700); err != nil {
		return nil, fmt.Errorf("create provider cache: %w", err)
	}
	// runtime 可能已按 provider 自己的 interval / 手动刷新更新 imported/ 下的副本；
	// 更新订阅前先把较新的副本回灌到持久 cache，避免下一次订阅更新又退回旧内容。
	syncProviderCache(previousDir, providerCacheDir)

	// 空 UA 退回 mishkaCoreInit 设置的全局默认 —— 用户没显式覆写时仍走 ClashMetaForAndroid
	effectiveUA := strings.TrimSpace(userAgent)
	if effectiveUA == "" {
		effectiveUA = currentUserAgent()
	}

	// mihomo HTTP / GeoIP downloadToPath 读 env；processLock 串行保证 set/unset 不被并发污染。
	if httpProxy != "" {
		_ = os.Setenv("HTTPS_PROXY", httpProxy)
		_ = os.Setenv("HTTP_PROXY", httpProxy)
		defer os.Unsetenv("HTTPS_PROXY")
		defer os.Unsetenv("HTTP_PROXY")
	}

	configPath := P.Join(workDir, "config.yaml")
	result := &FetchResult{}

	if force {
		_ = os.Remove(configPath)
	}
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		u, err := url.Parse(rawURL)
		if err != nil {
			return nil, fmt.Errorf("parse url: %w", err)
		}
		setProgress(token, FetchProgress{
			Action:      "FetchConfiguration",
			Args:        []string{u.Host},
			Progress:    -1,
			MaxProgress: -1,
		})
		if err := fetchURL(ctx, u, configPath, result, effectiveUA); err != nil {
			return nil, err
		}
	}

	raw, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	// age armor 加密的订阅保持加密落盘；UnmarshalRawConfig 内部用全局密钥（由
	// mishkaSetAgeSecretKey 在 fetch 前设置）在内存中解密以校验，运行时再由 mihomo 解密。
	rawCfg, err := config.UnmarshalRawConfig(raw)
	if err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	providersDir := P.Join(workDir, "providers")
	if err := os.MkdirAll(providersDir, 0700); err != nil {
		return nil, fmt.Errorf("create providers dir: %w", err)
	}
	providerItems := patchProvidersPath(rawCfg, providersDir, providerCacheDir)
	restoreProviderCache(workDir, providerItems)

	prefetchProviders(ctx, token, rawCfg, effectiveUA)

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	setProgress(token, FetchProgress{
		Action:      "Verifying",
		Args:        []string{},
		Progress:    0xffff,
		MaxProgress: 0xffff,
	})
	cfg, err := config.ParseRawConfig(rawCfg)
	if err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}
	destroyProviders(cfg)

	// 只有完整 Parse 成功后才把本次 provider 副本写回持久 cache。这样校验失败不会
	// 用半成品覆盖上一份已知可用缓存。cache 本身只是优化，落盘失败不影响本次 commit。
	persistProviderCache(workDir, providerItems)
	pruneProviderCache(providerCacheDir, providerItems)

	return result, nil
}

func setProgress(token int32, p FetchProgress) {
	if bytes, err := json.Marshal(p); err == nil {
		progressStore.Store(token, string(bytes))
	}
}

func fetchURL(ctx context.Context, u *url.URL, dest string, result *FetchResult, userAgent string) error {
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("unsupported scheme %s", u.Scheme)
	}

	subCtx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()

	header := http.Header{"User-Agent": []string{userAgent}}
	resp, err := clashHttp.HttpRequest(subCtx, u.String(), http.MethodGet, header, nil)
	if err != nil {
		return fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http status %d", resp.StatusCode)
	}

	parseUserinfo(resp.Header.Get("subscription-userinfo"), result)
	result.FileName = dispositionFileName(resp.Header.Get("Content-Disposition"))

	if err := os.MkdirAll(P.Dir(dest), 0700); err != nil {
		return err
	}
	n, err := writeFileAtomic(dest, resp.Body)
	if err != nil {
		return err
	}
	if n == 0 {
		_ = os.Remove(dest)
		return errors.New("empty response body")
	}
	return nil
}

// Content-Disposition 的 filename 常携带订阅名（subconverter / 机场面板惯例）。
// mime.ParseMediaType 原生解码 RFC 5987 的 filename* 扩展参数。
func dispositionFileName(header string) string {
	if header == "" {
		return ""
	}
	_, params, err := mime.ParseMediaType(header)
	if err != nil {
		return ""
	}
	name := strings.TrimSpace(params["filename"])
	if name == "" {
		return ""
	}
	// 非标准但常见：普通 filename 也被百分号编码；PathUnescape 不动 '+'（QueryUnescape 会转成空格）
	if strings.Contains(name, "%") {
		if decoded, err := url.PathUnescape(name); err == nil && strings.TrimSpace(decoded) != "" {
			name = strings.TrimSpace(decoded)
		}
	}
	// 防路径注入
	name = path.Base(strings.ReplaceAll(name, "\\", "/"))
	if name == "." || name == ".." || name == "/" {
		return ""
	}
	lower := strings.ToLower(name)
	for _, ext := range []string{".yaml", ".yml"} {
		if strings.HasSuffix(lower, ext) {
			name = name[:len(name)-len(ext)]
			break
		}
	}
	return strings.TrimSpace(name)
}

// subscription-userinfo 头格式：upload=xxx;download=yyy;total=zzz;expire=aaa
func parseUserinfo(header string, result *FetchResult) {
	if header == "" {
		return
	}
	for _, segment := range strings.Split(header, ";") {
		kv := strings.SplitN(strings.TrimSpace(segment), "=", 2)
		if len(kv) != 2 {
			continue
		}
		v, err := strconv.ParseInt(kv[1], 10, 64)
		if err != nil {
			continue
		}
		switch strings.ToLower(kv[0]) {
		case "upload":
			result.Upload = v
		case "download":
			result.Download = v
		case "total":
			result.Total = v
		case "expire":
			result.Expire = v
		}
	}
}

// 远程 provider 的 Parse path 继续使用 processing/providers/<basename>，完全保留旧校验
// 语义；持久 cache 仅按 kind + URL hash 做网络下载的复用层，不直接暴露给 mihomo。
func patchProvidersPath(cfg *config.RawConfig, providersDir, providerCacheDir string) []providerCacheItem {
	items := make([]providerCacheItem, 0, len(cfg.ProxyProvider)+len(cfg.RuleProvider))
	forEachProviders(cfg, func(_, _ int, key string, provider map[string]any, kind string) {
		urlStr, _ := provider["url"].(string)
		urlStr = strings.TrimSpace(urlStr)
		pathStr, _ := provider["path"].(string)
		if urlStr == "" && pathStr == "" {
			return
		}

		runtimeName := utils.MakeHash([]byte(urlStr)).String()
		if pathStr != "" {
			runtimeName = filepath.Base(pathStr)
		}
		runtimePath := P.Join("providers", runtimeName)
		provider["path"] = P.Join(providersDir, runtimeName)

		if urlStr == "" {
			return
		}
		hash := utils.MakeHash([]byte(urlStr)).String()
		cacheKey := P.Join(kind, hash)
		items = append(items, providerCacheItem{
			key:         key,
			cacheKey:    cacheKey,
			cachePath:   P.Join(providerCacheDir, cacheKey),
			runtimePath: runtimePath,
		})
	})
	return items
}

// processing/ 每次都会清空；命中持久 cache 时只做一次本地原子复制，随后原有
// prefetchProviders 的 os.Stat 就会跳过 HTTP 请求。保留 cache mtime 供 runtime interval 使用。
func restoreProviderCache(workDir string, items []providerCacheItem) {
	for _, item := range items {
		dest, ok := safeProfilePath(workDir, item.runtimePath)
		if !ok {
			continue
		}
		if _, err := os.Stat(dest); err == nil {
			continue
		}
		info, err := os.Stat(item.cachePath)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		_ = copyFileAtomicPreserveTime(item.cachePath, dest, info.ModTime())
	}
}

// 上次已提交的 config.yaml 能确定 URL cache key ↔ runtime 文件映射。每次更新先用它
// 回灌 imported/ 中可能被 mihomo 刷新的 provider；老版本也无需单独迁移标记。
func syncProviderCache(previousDir, providerCacheDir string) {
	for _, entry := range providerEntriesFromConfig(previousDir) {
		src, ok := safeProfilePath(previousDir, entry.runtimePath)
		if !ok {
			continue
		}
		dest, ok := safeCachePath(providerCacheDir, entry.cacheKey)
		if !ok {
			continue
		}
		srcInfo, err := os.Stat(src)
		if err != nil || !srcInfo.Mode().IsRegular() {
			continue
		}
		if destInfo, err := os.Stat(dest); err == nil && !srcInfo.ModTime().After(destInfo.ModTime()) {
			continue
		}
		_ = copyFileAtomicPreserveTime(src, dest, srcInfo.ModTime())
	}
}

func providerEntriesFromConfig(profileDir string) []providerCacheEntry {
	raw, err := os.ReadFile(P.Join(profileDir, "config.yaml"))
	if err != nil {
		return nil
	}
	cfg, err := config.UnmarshalRawConfig(raw)
	if err != nil {
		return nil
	}
	entries := make([]providerCacheEntry, 0, len(cfg.ProxyProvider)+len(cfg.RuleProvider))
	forEachProviders(cfg, func(_, _ int, _ string, provider map[string]any, kind string) {
		urlStr, _ := provider["url"].(string)
		urlStr = strings.TrimSpace(urlStr)
		if urlStr == "" {
			return
		}
		pathStr, _ := provider["path"].(string)
		hash := utils.MakeHash([]byte(urlStr)).String()
		runtimeName := hash
		if pathStr != "" {
			runtimeName = filepath.Base(pathStr)
		}
		entries = append(entries, providerCacheEntry{
			cacheKey:    P.Join(kind, hash),
			runtimePath: P.Join("providers", runtimeName),
		})
	})
	return entries
}

func safeProfilePath(root, relative string) (string, bool) {
	clean := filepath.Clean(relative)
	if clean == "." || clean == ".." || filepath.IsAbs(clean) || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return "", false
	}
	target := filepath.Join(root, clean)
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", false
	}
	return target, true
}

func safeCachePath(root, cacheKey string) (string, bool) {
	parts := strings.Split(P.Clean(cacheKey), "/")
	if len(parts) != 2 || (parts[0] != "rules" && parts[0] != "proxies") || parts[1] == "" || parts[1] == "." || parts[1] == ".." {
		return "", false
	}
	return filepath.Join(root, parts[0], parts[1]), true
}

func persistProviderCache(workDir string, items []providerCacheItem) {
	for _, item := range items {
		src, ok := safeProfilePath(workDir, item.runtimePath)
		if !ok {
			continue
		}
		info, err := os.Stat(src)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if cacheInfo, err := os.Stat(item.cachePath); err == nil && !info.ModTime().After(cacheInfo.ModTime()) {
			continue
		}
		_ = copyFileAtomicPreserveTime(src, item.cachePath, info.ModTime())
	}
}

func pruneProviderCache(providerCacheDir string, items []providerCacheItem) {
	active := make(map[string]struct{}, len(items))
	for _, item := range items {
		active[item.cacheKey] = struct{}{}
	}
	for _, kind := range []string{"proxies", "rules"} {
		dir := P.Join(providerCacheDir, kind)
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			cacheKey := P.Join(kind, entry.Name())
			if _, keep := active[cacheKey]; !keep {
				_ = os.Remove(P.Join(dir, entry.Name()))
			}
		}
	}
}

// best-effort：单个下载失败不阻塞 Parse；缺 provider 时 Parse 自己会报错。
func prefetchProviders(ctx context.Context, token int32, cfg *config.RawConfig, userAgent string) {
	type item struct {
		key  string
		url  string
		dest string
	}
	var items []item
	seen := make(map[string]struct{})
	forEachProviders(cfg, func(_, _ int, key string, provider map[string]any, _ string) {
		urlStr, _ := provider["url"].(string)
		dest, _ := provider["path"].(string)
		if urlStr == "" || dest == "" {
			return
		}
		if _, err := os.Stat(dest); err == nil {
			return
		}
		if _, exists := seen[dest]; exists {
			return
		}
		seen[dest] = struct{}{}
		items = append(items, item{key: key, url: urlStr, dest: dest})
	})

	total := len(items)
	if total == 0 {
		return
	}
	setProgress(token, FetchProgress{
		Action:      "FetchProviders",
		Args:        []string{items[0].key},
		Progress:    0,
		MaxProgress: total,
	})

	// 限流并发：模板订阅十几个 provider 常见，顺序拉取最坏是 N × fetchTimeout。
	// 每个 provider 仍各自计时，进度按完成数推进
	var done atomic.Int32
	var wg sync.WaitGroup
	sem := make(chan struct{}, prefetchConcurrency)
	for _, it := range items {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(it item) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			if u, err := url.Parse(it.url); err == nil {
				_ = fetchProvider(ctx, u, it.dest, userAgent)
			}
			setProgress(token, FetchProgress{
				Action:      "FetchProviders",
				Args:        []string{it.key},
				Progress:    int(done.Add(1)),
				MaxProgress: total,
			})
		}(it)
	}
	wg.Wait()
}

// 写临时文件再 rename（同目录 rename 在 ext4/f2fs 上原子）。直写目标路径时进程被杀 /
// 断电 / OOM kill 都会留下截断的非空 YAML，而 prefetch 只按 os.Stat 判存在就跳过，
// 坏 cache 会被后续更新持续命中，因此写 provider 与订阅文件都必须原子替换。
//
// 不能用 defer f.Close()：rename 前必须显式 Close 并检查错误，否则写缓冲的错误被吞掉。
func writeFileAtomic(dest string, src io.Reader) (int64, error) {
	if err := os.MkdirAll(path.Dir(dest), 0700); err != nil {
		return 0, err
	}
	tmp, err := os.CreateTemp(path.Dir(dest), path.Base(dest)+".tmp")
	if err != nil {
		return 0, err
	}
	tmpName := tmp.Name()
	fail := func(err error) (int64, error) {
		tmp.Close()
		os.Remove(tmpName)
		return 0, err
	}
	n, err := io.Copy(tmp, src)
	if err != nil {
		return fail(err)
	}
	if err := tmp.Sync(); err != nil {
		return fail(err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return 0, err
	}
	if err := os.Chmod(tmpName, 0600); err != nil {
		os.Remove(tmpName)
		return 0, err
	}
	if err := os.Rename(tmpName, dest); err != nil {
		os.Remove(tmpName)
		return 0, err
	}
	return n, nil
}

func copyFileAtomicPreserveTime(src, dest string, modTime time.Time) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if _, err := writeFileAtomic(dest, in); err != nil {
		return err
	}
	return os.Chtimes(dest, modTime, modTime)
}

func fetchProvider(ctx context.Context, u *url.URL, dest string, userAgent string) error {
	subCtx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	header := http.Header{"User-Agent": []string{userAgent}}
	resp, err := clashHttp.HttpRequest(subCtx, u.String(), http.MethodGet, header, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	if err := os.MkdirAll(path.Dir(dest), 0700); err != nil {
		return err
	}
	_, err = writeFileAtomic(dest, resp.Body)
	return err
}

func forEachProviders(cfg *config.RawConfig, fn func(index, total int, key string, provider map[string]any, kind string)) {
	total := len(cfg.ProxyProvider) + len(cfg.RuleProvider)
	idx := 0
	for k, v := range cfg.ProxyProvider {
		fn(idx, total, k, v, "proxies")
		idx++
	}
	for k, v := range cfg.RuleProvider {
		fn(idx, total, k, v, "rules")
		idx++
	}
}

func destroyProviders(cfg *config.Config) {
	for _, p := range cfg.Providers {
		if c, ok := any(p).(io.Closer); ok {
			_ = c.Close()
		}
	}
	for _, p := range cfg.RuleProviders {
		if c, ok := any(p).(io.Closer); ok {
			_ = c.Close()
		}
	}
}

func currentUserAgent() string {
	v := mishkaUserAgent.Load()
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	return "Mishka/dev"
}
