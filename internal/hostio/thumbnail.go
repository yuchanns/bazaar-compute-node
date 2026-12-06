package hostio

import (
	"bytes"
	"context"
	"image"
	"image/color"
	stddraw "image/draw"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

// thumbnail({stamp, max_side, quality}) re-encodes an inspected JPEG, PNG, GIF or
// WebP image as a JPEG whose longer side is at most max_side, never enlarging it.
// It answers {data, width, height, source_width, source_height}.
func (s *service) thumbnail(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	s.async(c, session, 0, func(context.Context) ([]any, error) {
		maxSide := field[int64](opts, "max_side")
		if maxSide <= 0 {
			return nil, codef(CodeInvalidArgument, "io: max_side must be positive")
		}
		quality := jpeg.DefaultQuality
		if q := field[int64](opts, "quality"); q != 0 {
			if q < 1 || q > 100 {
				return nil, codef(CodeInvalidArgument, "io: quality must be 1..100")
			}
			quality = int(q)
		}
		f, err := s.stamped(c, field[int64](opts, "stamp"))
		if err != nil {
			return nil, err
		}
		defer f.Close()
		src, _, err := image.Decode(f)
		if err != nil {
			return nil, coded(CodeInvalidArgument, err)
		}
		b := src.Bounds()
		w, h := scaled(b.Dx(), b.Dy(), int(maxSide))
		dst := image.NewRGBA(image.Rect(0, 0, w, h))
		stddraw.Draw(dst, dst.Bounds(), image.NewUniform(color.White), image.Point{}, stddraw.Src)
		draw.CatmullRom.Scale(dst, dst.Bounds(), src, b, draw.Over, nil)
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: quality}); err != nil {
			return nil, err
		}
		return []any{map[string]any{
			"data": buf.String(), "width": int64(w), "height": int64(h),
			"source_width": int64(b.Dx()), "source_height": int64(b.Dy()),
		}}, nil
	})
}

// scaled fits w×h within maxSide on its longer side, keeping the aspect ratio.
func scaled(w, h, maxSide int) (int, int) {
	long := max(w, h)
	if long <= maxSide {
		return w, h
	}
	return max(1, w*maxSide/long), max(1, h*maxSide/long)
}
