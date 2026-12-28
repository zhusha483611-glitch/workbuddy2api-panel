package panel

import (
	"encoding/json"
	"net/http/httptest"
	"os/exec"
	"slices"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestF1RunningBehavior(t *testing.T) {
	live := livecfg.New(livecfg.Snapshot{WebSearchOff: true})
	p := New(Config{Live: live, RunningBehavior: livecfg.Behavior{Mode: "enhanced", Allow: []string{"hosted_search", "length"}}, RunningPromptMode: "passthrough",
		LoadConfig: func() (any, error) { return map[string]any{"behavior": livecfg.Behavior{Mode: "native"}}, nil }})
	for _, want := range [][]string{{"length"}, {"hosted_search", "length"}} {
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest("GET", "/panel/api/config", nil))
		var got struct {
			Config  struct{ Behavior livecfg.Behavior }
			Running livecfg.Behavior `json:"running_behavior"`
			Active  []string         `json:"effective_allow"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Config.Behavior.Mode != "native" || got.Running.Mode != "enhanced" || !slices.Equal(got.Active, want) {
			t.Fatalf("config %d: %+v (%v)", w.Code, got, err)
		}
		live.Store(livecfg.Snapshot{})
	}
}

func TestF1BehaviorForm(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	const script = `
const fs = require('fs'), assert = require('assert/strict');
const src = fs.readFileSync('app.js','utf8'), html = fs.readFileSync('index.html','utf8');
const group = html.split('<fieldset id="behaviorAllow" disabled>')[1].split('</fieldset>')[0];
const boxes = Array.from(group.matchAll(/<input type="checkbox" value="(\w+)">/g), m => ({value:m[1]}));
assert.equal(new Set(boxes.map(b=>b.value)).size,12);
const el = {behavior_mode:{}, prompt_mode:{}, prompt_file:{}, api_key:{}, thinking_enabled:{type:'checkbox'}, hosted_web_search_enabled:{type:'checkbox'}};
const radio = {value:'client'}, handlers = {}, form = {elements:el, querySelectorAll:()=>[radio],querySelector:()=>radio,addEventListener:(k,fn)=>handlers[k]=fn};
const dom = {cfgForm:form,cfgKey:el.api_key,behaviorAllow:{elements:boxes},behaviorStatus:{},behaviorNote:{},cfgPath:{},cfgNote:{},btnEye:{},btnCfgReload:{}};
const $ = k=>dom[k], toast = m=>{throw Error(m)};
let cfgLoaded, managed=['api_key','prompt.file','thinking.client_priority','behavior.mode'];
const api = async()=>({config:{behavior:{mode:'native',allow:['length']},prompt:{mode:'passthrough',file:'managed'},api_key:'env',features:{},thinking:{}},api_key_env_managed:true,environment_managed_fields:managed,running_behavior:{mode:'enhanced',allow:['length']},running_prompt_mode:'passthrough',effective_allow:['length']});
eval(src.slice(src.indexOf('const CFG_MAP'),src.indexOf('/* ── 添加账号')));
(async()=>{
  await loadConfig();
  assert.ok(dom.behaviorAllow.disabled && el.behavior_mode.disabled && radio.disabled);
  assert.match(dom.behaviorStatus.textContent,/待重启.*运行中：enhanced.*当前有效授权：length/);
  assert.ok(boxes.find(b=>b.value==='length').checked);
  let patch=collectConfig();
  assert.ok(!patch.behavior && !patch.api_key && !patch.prompt.file && !('client_priority' in patch.thinking));
  managed=[]; await loadConfig();
  el.prompt_mode.value='append'; handlers.change({target:el.prompt_mode});
  assert.match(dom.behaviorNote.textContent,/冲突/);
  el.behavior_mode.value='enhanced'; assert.equal(refreshBehavior(),false);
  assert.equal(dom.behaviorAllow.disabled,false);
  boxes.find(b=>b.value==='prompt').checked=true; assert.ok(refreshBehavior());
  assert.deepEqual(collectConfig().behavior,{mode:'enhanced',allow:['prompt','length']});
  el.prompt_mode.value='passthrough'; boxes.forEach(b=>b.checked=false);
  assert.deepEqual(collectConfig().behavior.allow,[]);
})();`
	if out, err := exec.Command(node, "-e", script).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}
