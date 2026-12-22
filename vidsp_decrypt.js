// vidsp_decrypt.js — فك تشفير رابط بث vidsp عبر تشغيل دالة الموقع نفسها
// usage: node vidsp_decrypt.js <tear.js path> <seed> <file> <out.txt>
const fs = require('fs');
const vm = require('vm');
const tearPath = process.argv[2];
const seedArg = process.argv[3];
const fileArg = process.argv[4];
const outFile = process.argv[5];

const src = fs.readFileSync(tearPath, 'utf8');
const s = {
  console, atob, btoa, setTimeout, clearTimeout, setInterval, clearInterval,
  Math, Date, JSON, decodeURIComponent, encodeURIComponent, unescape, escape,
  String, Array, Object, Number, parseInt, parseFloat, isNaN, RegExp, Error,
};
s.window = s; s.self = s; s.document = {}; s.navigator = { userAgent: 'node' };
s.location = { href: 'https://v.vidsp.net/' };
vm.createContext(s);
try { vm.runInContext(src, s, { timeout: 8000 }); } catch (e) { /* إكمال */ }

const chars = { '0': '5', '1': '6', '2': '7', '5': '0', '6': '1', '7': '2' };
s.__seed = String(seedArg).replace(/[012567]/g, m => chars[m]);
s.__file = fileArg;
const remap = '{"0":"5","1":"6","2":"7","5":"0","6":"1","7":"2"}';
try {
  const out = vm.runInContext(
    'decrypt(__file,__seed).replace(/[012567]/g, m => (' + remap + ')[m])',
    s, { timeout: 20000 });
  const m = String(out).match(/https?:[^\x00-\x20"']+/);
  fs.writeFileSync(outFile, m ? m[0] : '');
} catch (e) {
  fs.writeFileSync(outFile, 'ERR:' + e.message);
  process.exit(3);
}
process.exit(0);
