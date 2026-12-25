// Gold anchors are turn numbers, not model-defined topic names. Used only after dispatch.
// The three guards and the two-target turns remain visible outside the primary denominator.
export const gold = {
  1:'new',2:'new',3:1,4:2,5:'aside',6:2,7:1,8:1,
  9:'new',10:'derive:9',11:10,12:9,
  13:'split',14:'clarify',15:'subtopic',16:'subtopic',
  17:'split',18:'event',19:17,
  20:'new',21:'deny',22:'new',23:'deny',24:'silent',25:22
}
export function score(row) {
  const want=gold[row.id]
  if(want===undefined)throw Error('unknown scenario')
  if(['split','subtopic','event','deny','silent'].includes(want))return null
  if(row.error)return false
  if(typeof want==='number')return row.outcome==='existing' && row.anchor===want
  if(want==='derive:9')return row.outcome==='new' && row.references.includes(9)
  return row.outcome===want
}
export function distribution(values) {
  if(!values.length)return null
  if(values.some(v=>!Number.isFinite(v)||v<0))throw Error('missing/invalid measurement')
  const s=values.slice().sort((a,b)=>a-b)
  const total=s.reduce((a,b)=>a+b,0)
  return {n:s.length,total,mean:total/s.length,p50:s[Math.ceil(.5*s.length)-1],p95:s[Math.ceil(.95*s.length)-1]}
}
export function summarize(rows) {
  const scored=rows.filter(r=>score(r)!==null)
  const turns=rows.filter(r=>r.id!==18)
  const model=turns.filter(r=>r.calls.length)
  const calls=model.flatMap(r=>r.calls)
  const sum=(r,k)=>r.calls.reduce((a,c)=>a+c[k],0)
  const correct=rs=>({pass:rs.filter(score).length,n:rs.length})
  const ms=rs=>distribution(rs.map(r=>sum(r,'serviceMs')))
  const measured=calls.every(c=>[c.input,c.output,c.serviceMs].every(x=>Number.isFinite(x)&&x>=0))
  return {
    routed:correct(scored),returns:correct(scored.filter(r=>typeof gold[r.id]==='number')),
    groups:Object.fromEntries(['A','B','C','D','E'].map(g=>[g,correct(scored.filter(r=>r.group===g))])),
    errors:turns.filter(r=>r.error).map(r=>r.id), userTurns:turns.length,modelTurns:model.length,
    calls:calls.length,rechecks:calls.filter(c=>c.recheck).length,
    missingReceipts:calls.filter(c=>![c.input,c.output,c.serviceMs].every(x=>Number.isFinite(x)&&x>=0)).length,
    serviceMs:measured?ms(model):null,singleMs:measured?ms(model.filter(r=>r.calls.length===1)):null,
    multiMs:measured?ms(model.filter(r=>r.calls.length>1)):null,
    wallMs:turns.every(r=>Number.isFinite(r.wallMs))?distribution(turns.map(r=>r.wallMs)):null,input:measured?distribution(calls.map(c=>c.input)):null,output:measured?distribution(calls.map(c=>c.output)):null,
    tokensPerModelTurn:measured?distribution(model.map(r=>sum(r,'input')+sum(r,'output'))):null,
    tokensPerUserTurn:measured?distribution(turns.map(r=>sum(r,'input')+sum(r,'output'))):null
  }
}
