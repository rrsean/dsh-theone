import {spawn} from 'node:child_process'
import {createInterface} from 'node:readline'
import {fileURLToPath} from 'node:url'
import {replay} from './replay.js'
import {summarize} from './grade.js'

function bedrock(){
 const child=spawn('python3',['-u',fileURLToPath(new URL('./bedrock.py',import.meta.url))],{
   stdio:['pipe','pipe','inherit']
 })
 const lines=createInterface({input:child.stdout})[Symbol.asyncIterator]()
 let queue=Promise.resolve(), count=0
 const complete=({system,payload,signal})=>{
   const result=queue.then(async()=>{
     signal.throwIfAborted()
     if(++count>56)throw Error('call cap reached')
     child.stdin.write(JSON.stringify({system,payload})+'\n')
     const line=await lines.next()
     if(line.done)throw Error('Bedrock adapter stopped')
     return JSON.parse(line.value)
   })
   queue=result.catch(()=>{})
   return result
 }
 return {complete,close:()=>child.stdin.end()}
}
const mode=process.argv[2]??'rules'
if(!['rules','bedrock'].includes(mode))throw Error('Choose rules or bedrock')
const provider=mode==='bedrock'?bedrock():null
try {
 const rows=await replay(provider?.complete,{serial:true})
 console.log(JSON.stringify({mode,summary:summarize(rows),rows},null,2))
} finally {provider?.close()}
