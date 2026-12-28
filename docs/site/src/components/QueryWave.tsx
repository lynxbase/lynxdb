import {useEffect, useRef, type ReactNode} from 'react';

// Render at one pixel per printed dot. CSS scales the grid without smoothing it.
export default function QueryWave({className}: {className: string}): ReactNode {
  const ref = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const canvas = ref.current!;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;

    const motion = window.matchMedia(
      '(min-width: 997px) and (hover: hover) and (prefers-reduced-motion: no-preference)',
    );
    const colors = ['#1f4bff', '#5978ff', '#fff0dc', '#ffbc8f', '#e8382c', '#ff8f2b'];
    const screen = [0, 2, 3, 1];
    let frame = 0;
    let visible = false;
    let previous = 0;
    let elapsed = 0;

    const paint = (time: number) => {
      const {width, height} = canvas;
      ctx.clearRect(0, 0, width, height);
      for (let x = 0; x < width; x++) {
        const u = x / width;
        const center = 1.15 - u + .19 * Math.sin(8 * u + .34 * Math.sin(time))
          + .06 * Math.cos(13 * u - time);
        const spread = .24 + .07 * Math.cos(u * 12 + time);
        for (let y = 0; y < height; y++) {
          const d = (y / height - center) / spread;
          if (Math.abs(d) > 1.35) continue;
          const threshold = (screen[(x % 2) + 2 * (y % 2)] + ((x * 71 + y * 137) % 97) / 97) / 4;
          if (threshold > 1.45 - Math.abs(d) * 1.13) continue;
          const band = Math.max(0, Math.min(5, Math.floor(d * 3.8 + 2.4 + threshold)));
          ctx.fillStyle = colors[band];
          ctx.fillRect(x, y, 1, 1);
        }
      }
    };

    function tick(now: number) {
      if (now - previous >= 40) {
        elapsed += Math.min(now - previous, 80) / 1700;
        previous = now;
        paint(elapsed);
      }
      frame = requestAnimationFrame(tick);
    }

    function sync() {
      cancelAnimationFrame(frame);
      if (visible && motion.matches && !document.hidden) frame = requestAnimationFrame(tick);
    }

    const resize = new ResizeObserver(() => {
      canvas.width = Math.ceil(canvas.clientWidth / 4);
      canvas.height = Math.ceil(canvas.clientHeight / 4);
      paint(elapsed);
    });
    const observer = new IntersectionObserver(([entry]) => {
      visible = entry.isIntersecting;
      sync();
    });
    resize.observe(canvas);
    observer.observe(canvas);
    motion.addEventListener('change', sync);
    document.addEventListener('visibilitychange', sync);
    return () => {
      resize.disconnect();
      observer.disconnect();
      cancelAnimationFrame(frame);
      motion.removeEventListener('change', sync);
      document.removeEventListener('visibilitychange', sync);
    };
  }, []);

  return <canvas ref={ref} className={className} aria-hidden="true" />;
}
