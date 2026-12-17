// Dựng site GitHub Pages: chỉ bài học và tài liệu đi kèm, KHÔNG có portal.
//
// Chạy (từ thư mục gốc):   node scripts/build_pages.mjs   → ra thư mục _site/
// Workflow .github/workflows/pages.yml chạy script này rồi deploy _site/.
//
// Site gồm: lessons/, reference/, assets/, summaries/, research/, README.md của labs, và index.html (mục lục sinh tự động,
// bài xếp theo phần học như portal: scripts/course-parts.mjs; bài chưa có trong PARTS vào nhóm "Khác").
// Link "Kafka" (../README.md) trong bài được đổi về trang mục lục; đoạn văn có link sang portal bị bỏ.
import fs from 'node:fs';
import path from 'node:path';
import { PARTS } from './course-parts.mjs';

const ROOT = path.resolve(path.dirname(new URL(import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, '$1')), '..');
const OUT = path.join(ROOT, '_site');
const DIRS = ['lessons', 'reference', 'assets', 'summaries', 'research'];

fs.rmSync(OUT, { recursive: true, force: true });
for (const d of DIRS) fs.cpSync(path.join(ROOT, d), path.join(OUT, d), { recursive: true });

// README.md của từng lab (reference/ có link tới), không chép code lab.
for (const lab of fs.readdirSync(path.join(ROOT, 'labs'))) {
  const src = path.join(ROOT, 'labs', lab, 'README.md');
  if (fs.existsSync(src)) {
    fs.mkdirSync(path.join(OUT, 'labs', lab), { recursive: true });
    fs.copyFileSync(src, path.join(OUT, 'labs', lab, 'README.md'));
  }
}

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const decode = (s) => s.replace(/&amp;/g, '&');

// Đổi link README.md về mục lục; lấy tiêu đề cho mục lục.
function pages(dir) {
  const list = [];
  for (const f of fs.readdirSync(path.join(OUT, dir)).filter((f) => f.endsWith('.html')).sort()) {
    const p = path.join(OUT, dir, f);
    const html = fs.readFileSync(p, 'utf8');
    fs.writeFileSync(p, html
      .replaceAll('href="../README.md"', 'href="../"')
      // Portal không lên Pages: bỏ đoạn văn trỏ sang portal.
      .replace(/<p>(?:(?!<\/p>)[\s\S])*?href="\.\.\/portal\/[\s\S]*?<\/p>\s*/g, ''));
    const title = decode((html.match(/<title>([^<]*)<\/title>/) || [, f])[1].trim());
    list.push({ href: `${dir}/${f}`, title });
  }
  return list;
}

const lessons = pages('lessons');
const refs = pages('reference');
const li = (x) => `  <li><a href="${x.href}">${esc(x.title)}</a></li>`;
const group = (title, items) => items.length ? `<h2>${esc(title)}</h2>\n<ul>\n${items.map(li).join('\n')}\n</ul>` : '';

const byStem = new Map(lessons.map((x) => [path.basename(x.href, '.html'), x]));
const groups = PARTS.map((p) => group(p.title, p.lessons.filter((s) => byStem.has(s)).map((s) => byStem.get(s))));
const listed = new Set(PARTS.flatMap((p) => p.lessons));
groups.push(group('Khác', lessons.filter((x) => !listed.has(path.basename(x.href, '.html')))));
groups.push(group('Bảng tra', refs));

fs.writeFileSync(path.join(OUT, 'index.html'), `<!doctype html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Kafka: bài học</title>
<link rel="stylesheet" href="assets/style.css">
</head>
<body>
<main>
<h1>Kafka: bài học</h1>
${groups.filter(Boolean).join('\n')}
</main>
</body>
</html>
`);
fs.writeFileSync(path.join(OUT, '.nojekyll'), '');
console.log(`_site: ${lessons.length} bài, ${refs.length} bảng tra`);
