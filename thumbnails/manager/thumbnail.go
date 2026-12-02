// Copyright 2018-2021 CERN
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// In applying this license, CERN does not waive the privileges and immunities
// granted to it by virtue of its status as an Intergovernmental Organization
// or submit itself to any jurisdiction.

package manager

import (
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	"image"
	"image/color"
	"io"

	"github.com/cernbox/reva-plugins/thumbnails/cache"
	"github.com/cernbox/reva-plugins/thumbnails/cache/registry"
	"github.com/cs3org/reva/v3/pkg/errtypes"
	"github.com/cs3org/reva/v3/pkg/mime"
	"github.com/cs3org/reva/v3/pkg/storage/utils/downloader"
	"github.com/disintegration/imaging"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"

	// load all the cache drivers
	_ "github.com/cernbox/reva-plugins/thumbnails/cache/loader"

	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"

	hhtiff "github.com/hhrutter/tiff"
)

// FileType is the output format of the thumbnail
type FileType int

const (
	// PNGType is the value to specify a PNF output
	PNGType FileType = iota
	// JPEGType is the value to specify a JPEG output
	JPEGType
	// BMPType is the value to specify a BMP output
	BMPType
	// TIFFType is the value to specify a TIFF output
	TIFFType
)

// Config is the config for the Thumbnail service
type Config struct {
	Quality          int
	FixedResolutions []string
	Cache            string
	CacheDrivers     map[string]map[string]interface{}
}

// Thumbnail is the service that generates thumbnails
type Thumbnail struct {
	c                *Config
	downloader       downloader.Downloader
	cache            cache.Cache
	log              *zerolog.Logger
	fixedResolutions Resolutions
}

// NewThumbnail creates a new Thumbnail service that generates thumbnails
func NewThumbnail(d downloader.Downloader, c *Config, log *zerolog.Logger) (*Thumbnail, error) {
	res, err := ParseResolutions(c.FixedResolutions)
	if err != nil {
		return nil, errors.Wrap(err, "thumbnails: error parsing resolutions")
	}
	t := &Thumbnail{
		c:                c,
		downloader:       d,
		log:              log,
		fixedResolutions: res,
	}
	err = t.initCache()
	if err != nil {
		return nil, errors.Wrap(err, "thumbnails: error initting the cache")
	}
	return t, nil
}

// GetThumbnail generate a thumbnail from the file, returning the thumb and the mimetype of the thumb.
// The mimetype depends on the out type (PNG, JPEG, BMP).
// If a cache is enabled in the configuration, it will first check if the file with the given etag
// was already generated and saved into the cache.
func (t *Thumbnail) GetThumbnail(ctx context.Context, file, etag string, width, height int, outType FileType) ([]byte, string, error) {
	log := t.log.With().Str("file", file).Str("etag", etag).Int("width", width).Int("height", height).Logger()
	if d, err := t.cache.Get(file, etag, width, height); err == nil {
		log.Debug().Msg("thumbnails: cache hit")
		return d, "", nil
	}

	log.Debug().Msg("thumbnails: cache miss")

	r, err := t.downloader.Download(ctx, file, "")
	if err != nil {
		return nil, "", errors.Wrap(err, "thumbnails: error downloading file "+file)
	}
	defer r.Close()

	// Buffer the file so we can retry with a different decoder if needed.
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, "", errors.Wrap(err, "thumbnails: error reading file "+file)
	}

	img, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil && stderrors.Is(err, io.ErrUnexpectedEOF) {
		// Some TIFFs (e.g. scanner output) have LZW streams without an EOI code,
		// which x/image/tiff rejects. hhrutter/tiff tolerates them.
		alt, altErr := hhtiff.Decode(bytes.NewReader(raw))
		if altErr == nil {
			log.Info().Msgf("thumbnails: decoded %s with fallback tiff decoder", file)
			img, err = alt, nil
		} else {
			log.Warn().Err(altErr).Msgf("thumbnails: fallback tiff decoder also failed for %s", file)
		}
	} else {
		log.Debug().Err(err).Msgf("thumbnails: finished decoding %s", file)
	}
	if err != nil {
		return nil, "", errors.Wrap(err, "thumbnails: error decoding file "+file)
	}

	resolution := image.Rect(0, 0, width, height)
	match := t.fixedResolutions.MatchOrResize(resolution, img.Bounds())
	thumb := imaging.Thumbnail(img, match.Dx(), match.Dy(), imaging.Linear)
	log.Debug().Msgf("thumbnails: finished resize %s", file)

	// formats without an alpha channel would render transparent pixels as
	// black, so flatten them onto a white background instead
	if !supportsTransparency(outType) {
		thumb = flatten(thumb, color.White)
	}

	var buf bytes.Buffer
	format, opts := t.getEncoderFormat(outType)
	err = imaging.Encode(&buf, thumb, format, opts...)
	if err != nil {
		return nil, "", errors.Wrap(err, "thumbnails: error encoding image")
	}
	log.Debug().Msgf("thumbnails: finished re-encoding %s", file)

	data := buf.Bytes()
	err = t.cache.Set(file, etag, width, height, data)

	if err != nil {
		log.Warn().Msgf("failed to save data into the cache for %s", file)
	} else {
		t.log.Debug().Msg("saved thumbnail into cache")
	}

	return data, getMimeType(outType), nil
}

// supportsTransparency reports whether the output format can carry an alpha channel.
func supportsTransparency(ttype FileType) bool {
	switch ttype {
	case PNGType, BMPType:
		return true
	default:
		return false
	}
}

// flatten composites img over a background of the given color, so transparent
// areas take that color instead of being encoded as black.
func flatten(img *image.NRGBA, bg color.Color) *image.NRGBA {
	if img.Opaque() {
		return img
	}
	b := img.Bounds()
	return imaging.OverlayCenter(imaging.New(b.Dx(), b.Dy(), bg), img, 1.0)
}

func getMimeType(ttype FileType) string {
	switch ttype {
	case PNGType:
		return mime.Detect(false, ".png")
	case BMPType:
		return mime.Detect(false, ".bmp")
	case TIFFType:
		return mime.Detect(false, ".tiff")
	default:
		return mime.Detect(false, ".jpg")
	}
}

func (t *Thumbnail) getEncoderFormat(ttype FileType) (imaging.Format, []imaging.EncodeOption) {
	switch ttype {
	case PNGType:
		return imaging.PNG, nil
	case BMPType:
		return imaging.BMP, nil
	case TIFFType:
		return imaging.TIFF, nil
	default:
		return imaging.JPEG, []imaging.EncodeOption{imaging.JPEGQuality(t.c.Quality)}
	}
}

func (t *Thumbnail) initCache() error {
	if t.c.Cache == "" {
		t.cache = cache.NewNoCache()
		return nil
	}
	f, ok := registry.NewFuncs[t.c.Cache]
	if !ok {
		return errtypes.NotFound(fmt.Sprintf("driver %s not found for thumbnails cache", t.c.Cache))
	}
	c, ok := t.c.CacheDrivers[t.c.Cache]
	if !ok {
		// if the user did not provide the config
		// just use an empty config
		c = make(map[string]interface{})
	}
	cache, err := f(c)
	if err != nil {
		return err
	}
	t.cache = cache
	return nil
}
