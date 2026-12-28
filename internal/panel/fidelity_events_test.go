package panel

import (
	"os/exec"
	"testing"
)

func TestF2EventDetail(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	const script = `
const fs=require('fs'), assert=require('assert/strict');
const src=fs.readFileSync('app.js','utf8');
const els={}, $=id=>els[id] ||= {value:'', classList:{add(){}}, focus(){}}, setHTML=(el,s)=>el.innerHTML=s, remarkLabel=x=>x;
let eventRows=[], rawEventsData=[
  {model:'old', finish_reason:'stop', attempts:3, total_tokens:77},
  {model:'alias', model_eff:'<real>', realm:'cn', attempts:1, credit_known:true, fidelity:{upstream_calls:2,transport_retries:0,semantic_retries:1,probe_calls:0,hosted_tool_calls:0,upstream_ms:12,original_finish:'length',returned_finish:'completed',changes:['length','<tag>'],visible_tokens:32,billed_tokens:42,missing_usage:0}},
  {model:'partial', status:'<bad>', fidelity:{upstream_calls:1,visible_tokens:0,missing_usage:1,original_finish:'<end>'}},
  {model:'rejected',status:400,fidelity:{upstream_calls:0}},
];
eval(src.slice(src.indexOf('function esc(s)'),src.indexOf('\n}',src.indexOf('function esc(s)'))+2)+'\n'+src.slice(src.indexOf('function eventOK('),src.indexOf('// 筛选下拉记住上次选择')));
renderEventTable();
const table=$('eventTableBody').innerHTML;
assert.doesNotMatch(table,/<bad>|<real>/);
for (const s of ['出站 2 次','出站 0 次','0 积分','—（缺报）']) assert.ok(table.includes(s),table);
function open(i){
  $('eventTableBody').onclick({target:{closest:()=>({dataset:{ev:i}})}});
  return $('evCtxBody').innerHTML;
}
assert.match(open(0),/old.*3.*stop.*77.*没有分段统计/);
const detail=open(1);
for (const s of ['alias','&lt;real&gt;','2 次 HTTP','12 ms','传输重试 0','语义续写 1','探测 0','托管工具执行（另计） 0','上游 length → 客户端 completed','length、&lt;tag&gt;','客户端可见 32 · 账单已知合计 42','没有记录上下文']) assert.ok(detail.includes(s),detail);
assert.doesNotMatch(detail,/<real>|<tag>/);
assert.match(open(2),/&lt;end&gt;.*客户端可见 0 · 账单已知合计 — · 缺报 1 段.*已知积分.*<pre>—<\/pre>/);
assert.match(open(3),/实际模型.*未出站/);
assert.equal(formatEventNum(0),'0'); assert.equal(formatEventNum(undefined),'—');`
	if out, err := exec.Command(node, "-e", script).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}
