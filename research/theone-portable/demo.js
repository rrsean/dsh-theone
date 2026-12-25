import {Bridge} from './bridge.js'
import {mkdtempSync,rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {execFileSync} from 'node:child_process'
const trip={name:'travel',run:async ({history})=>'行程助手，读到本话题 '+history.length/2+' 轮历史'}
const code={name:'code',run:async request=>execFileSync(process.execPath,['--input-type=module','-e',
  "import fs from 'node:fs';const r=JSON.parse(fs.readFileSync(0));process.stdout.write('独立进程，读到本话题 '+r.history.length/2+' 轮历史')"],{input:JSON.stringify(request),encoding:'utf8'})}
const calc={name:'calc',run:async ({text})=>text==='18×7'?'126':'未配置该算式'}
const dir=mkdtempSync(join(tmpdir(),'theone-'))
const app=new Bridge({dir,scope:['demo','user1','dm'],select:c=>c.title==='行程'?trip:c.title==='代码'?code:calc})
try{
  for(const [i,text] of ['新话题：行程','新话题：代码','18×7','继续','回到行程'].entries()){
    const result=await app.receive({id:String(i),text})
    console.log(text,'→',result.title,result.agent,result.thread.slice(0,13),result.answer)
  }
}finally{app.close();rmSync(dir,{recursive:true})}
