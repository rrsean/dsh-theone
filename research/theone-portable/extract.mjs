import fs from 'node:fs'
import {resolve,dirname} from 'node:path'
import {createRequire} from 'node:module'
import {execFileSync} from 'node:child_process'
import {fileURLToPath} from 'node:url'
import {createHash} from 'node:crypto'
const here=dirname(fileURLToPath(import.meta.url))
const repo=process.argv[2] ? resolve(process.argv[2]) : resolve(here, '../..')
const rev='5c96ea442c80f80958da60ed6efddeee5aa6882c'
const ts=createRequire(repo+'/package.json')('typescript')
process.chdir(here)
const sha=s=>createHash('sha256').update(s).digest('hex')
const read=file=>execFileSync('git',['-C',repo,'show',rev+':'+file],{encoding:'utf8'})
const manifest={repo:'https://github.com/YunongDai2005/dsh-theone',rev,typescript:ts.version,files:{}}
const seen=new Set()
function emit(base){
 if(seen.has(base))return
 seen.add(base)
 const file=base+'.ts'
 const raw=read(file)
 let out=ts.transpileModule(raw,{fileName:file,compilerOptions:{target:ts.ScriptTarget.ES2024,module:ts.ModuleKind.ESNext,rewriteRelativeImportExtensions:true}}).outputText
 const compiled=out
 if(base==='src/analysis-budget')out=out.replace("import { symbols } from '@deepseek-ai/cordis';","").replace('Reflect.get(runtime, symbols.original) ?? runtime','runtime')
 if(['src/model-json','src/llm-router'].includes(base))out=out.replace("import { SessionId } from '@deepseek-ai/dsh-session';","").replaceAll('SessionId(randomUUID())','randomUUID()')
 for(const imp of ts.preProcessFile(out,true,true).importedFiles){
   const id=imp.fileName
   if(id.startsWith('node:'))continue
   if(!id.startsWith('.') || !id.endsWith('.js'))throw Error(file+' external: '+id)
   emit(dirname(base)==='tests'?'src/'+id.split('/').at(-1).slice(0,-3):'src/'+id.slice(2,-3))
 }
 fs.mkdirSync(dirname(base),{recursive:true})
 fs.writeFileSync(base+'.js',out)
 manifest.files[file]={sourceSHA256:sha(raw),resultSHA256:sha(out),runtimeEdit:out!==compiled}
}
for(const m of ['router','routing-bindings','routing-shadow','routing-evidence','topic-memory','history-catalog','llm-router','linkage','store','model-json','fact-flow'])emit('src/'+m)
for(const t of ['router','store','routing-experiments','facts','catalog-duplicates','grouping','merge-undo','sqlite','work-scheduler','work-store'])emit('tests/'+t+'.test')
fs.writeFileSync('LICENSE',read('LICENSE'))
fs.writeFileSync('manifest.json',JSON.stringify(manifest,null,2)+'\n')
console.log('Extracted',seen.size,'files, runtime edits:',Object.keys(manifest.files).filter(f=>manifest.files[f].runtimeEdit))
fs.mkdirSync('fixtures',{recursive:true})
fs.writeFileSync('fixtures/contexts.json',read('fixtures/contexts.json'))
