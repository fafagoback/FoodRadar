// Precompile the existing utility classes and static icons before publishing.
import {readFile,writeFile,copyFile,mkdir} from 'node:fs/promises';
import path from 'node:path';
import {execFileSync} from 'node:child_process';
const dir=path.resolve(process.argv[2]||'web');
const htmlPath=path.join(dir,'index.html');
let html=await readFile(htmlPath,'utf8');
const cdn=/<script src="https:\/\/cdn\.tailwindcss\.com"><\/script>\s*<script>\s*tailwind\.config\s*=\s*([\s\S]*?)\s*<\/script>/;
const m=html.match(cdn);
if(!m)throw Error('Tailwind configuration not found');
const tmp=path.join(dir,'.tailwind-build.cjs'),input=path.join(dir,'.tailwind-input.css');
await writeFile(tmp,'module.exports = {...('+m[1].trim().replace(/;$/,'')+'),content:'+JSON.stringify([dir+'/**/*.{html,js,mjs}'])+'};');
await writeFile(input,'@tailwind base;\n@tailwind components;\n@tailwind utilities;\n');
execFileSync(process.execPath,[path.resolve('node_modules/tailwindcss/lib/cli.js'),'-c',tmp,'-i',input,'-o',path.join(dir,'utility.css'),'--minify'],{stdio:'inherit'});
const {unlink}=await import('node:fs/promises');await Promise.all([unlink(tmp),unlink(input)]);
html=html.replace(cdn,'<link rel="stylesheet" href="utility.css">');
const matches=[...html.matchAll(/<i\b([^>]*\bdata-lucide="([^"]+)"[^>]*)>\s*<\/i>/g)];
for(const [whole,attrs,name] of matches){
 const canonical=name==='plus-circle'?'circle-plus':name;
 if(!/^[a-z0-9-]+$/.test(canonical))throw Error('Invalid icon '+name);
 const raw=await readFile(path.resolve('node_modules/lucide-static/icons/'+canonical+'.svg'),'utf8');
 const extra=attrs.replace(/\s*data-lucide="[^"]+"/,'').trim();
 const originalClass=extra.match(/\bclass="([^"]*)"/)?.[1]||'';
 const remaining=extra.replace(/\bclass="[^"]*"/,'').trim();
 const svg=raw.replace(/<svg\b[^>]*>/,tag=>{
   const noClass=tag.replace(/\sclass="[^"]*"/,'').replace(/>$/,'');
   return noClass+' class="lucide lucide-'+name+' '+originalClass+'" '+remaining+' aria-hidden="true">';
 }).trim();
 html=html.replace(whole,svg);
}
await mkdir(path.join(dir,'vendor'),{recursive:true});
await copyFile(path.resolve('node_modules/lucide/dist/umd/lucide.min.js'),path.join(dir,'vendor/lucide.min.js'));
html=html.replace(/<script defer src="https:\/\/unpkg\.com\/lucide@latest"><\/script>/,'<script defer src="vendor/lucide.min.js"></script>');
await writeFile(htmlPath,html);
console.log('Compiled utility CSS and '+matches.length+' fixed icons');
