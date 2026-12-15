<script>

import { getJSON, postJSON } from '../../datasets/src/funcJSON.js'
import Table from './Table.svelte'
import Tabs from './Tabs.svelte'
import Details from './ProjectGroupDetails.svelte'
import DynamicSelect from '../../datasets/src/DynamicSelect.svelte'
import { flashtime } from '../../util.js'
import { closeProject, setExpiryProject, treatItems } from './util.js'

const inactive = ['inactive'];
let table;


let selectedProjs = []
let notif = {errors: {}, messages: {}};
let detailsVisible = false;
let addItem;
let purgeConfirm;
let creatingNewProjectGroup = false;

let newpg_name;
let newpg_head_id;
let projects;


const tablefields = [
  {id: 'name', name: 'Name', type: 'str', multi: false},
  {id: 'projects', name: '', help: 'Projects', type: 'icon', icon: 'project-diagram', links: 'proj_ids', linkroute: '#/projects'},
  {id: 'start', name: 'Registered', type: 'str', multi: false},
  {id: 'head', name: 'Responsible', type: 'str', multi: false},
  {id: 'nrusers', name: 'Nr active users', type: 'str', multi: false},
  {id: 'actions', name: '', type: 'button', multi: true, confirm: []},
];

const fixedbuttons = [
]


export function newDataset(projid, _projs, _notif) {
  window.open(`/datasets/new/${projid}/`, '_blank');
} 


const actionmap = {
  'close': closeProject,
}
async function doAction(action, projid, invalue_placeholder_list) {
  let pass_value = false;
  if (invalue_placeholder_list) {
    pass_value = invalue_placeholder_list[0];
  }
  await actionmap[action](projid, projects, pass_value, notif);
  // Update notifs
  projects = projects;
  updateNotif();
}

function showDetails(event) {
  detailsVisible = event.detail.ids;
}


function setConfirm() {
  purgeConfirm = true;
  setTimeout(() => { purgeConfirm = false} , flashtime);
}

async function getPgroupDetails(projid) {
  const resp = await getJSON(`/show/pgroup/${projid}`);
  let txt =  `
    <p><span class="has-text-weight-bold">Storage amount: </span> ${resp.stored_total_xbytes}</p>
    `;
    txt = `${txt}
    <hr>
    ${Object.entries(resp.nrstoredfiles).map(x => {return `<div>${x[1]} stored files of type ${x[0]}</div>`;}).join('')}
    `;
    return txt;
}


function updateNotif() {
  Object.entries(notif.errors)
    .filter(x => x[1])
    .forEach(([msg,v]) => setTimeout(function(msg) { notif.errors[msg] = 0 } , flashtime, msg));
  Object.entries(notif.messages)
    .filter(x => x[1])
    .forEach(([msg,v]) => setTimeout(function(msg) { notif.messages[msg] = 0 } , flashtime, msg));
  notif = notif;
}


async function archiveProject() {
  for (let projid of selectedProjs) {
    await closeProject(projid, projects, notif);
  }
  updateNotif();
  projects = projects;
}


function cancelNewProjectGroup() {
  creatingNewProjectGroup = false;
  newpg_name = '';
  newpg_head_id = false;
}

async function newProjectGroup() {
  let postdata = {
    name: newproj_name,
    head_id: newpg_head_id,
  };
  const resp = await postJSON('datasets/save/pgroup/', postdata);
  if (!resp.ok) {
    const msg = resp.error;
    notif.errors[msg] = 1;
    setTimeout(function(msg) { notif.errors[msg] = 0 } , flashtime, msg);
  } else {
    addItem(resp.project)
    cancelNewProjectGroup();
  }
}

</script>

<Tabs tabshow="Project Groups" notif={notif} />

<a class="button is-small" title="New project group" on:click={e => creatingNewProjectGroup = true}>New project group</a>

{#if creatingNewProjectGroup}
<div class="box">
  <h5 class="title is-5">New project group
  <button on:click={cancelNewProjectGroup} class="button is-small is-danger">Cancel</button>
  </h5>
  <div class="field">
  <input class="input" bind:value={newpg_name} type="text" placeholder="Project group name"> 
  </div>

  <div class="field">
    <label class="label">Project group head</label>
    <div class="select">
      <select bind:value={newpg_head_id}>
      {#each staff as {id, name}}
        <option value={id}>{name}</option>
      {/each}
      </select>
    </div>
  </div>
  <p class="is-size-7">Only PI users and admin can create project groups</p>

  <button class="button is-success" on:click={newProjectGroup}>Save</button>
</div>
{/if}

<Table tab="ProjectGroups"
  bind:items={projects}
  bind:addItem={addItem}
  bind:notif={notif}
  bind:selected={selectedProjs}
  fetchUrl="/show/pgroups"
  findUrl="/show/pgroups"
  defaultQ="active:true "
  search_examples="type:cf, from:2025, to:20250801, from:202504, active:true/false/yes/no, expiring:true/..., user:username"
  getdetails={getPgroupDetails}
  fixedbuttons={fixedbuttons}
  fields={tablefields}
  inactive={inactive}
  on:detailview={showDetails}
  allowedActions={Object.keys(actionmap)}
  on:rowAction={e => doAction(e.detail.action, e.detail.id, e.detail.values)}
  />

{#if detailsVisible}
<Details closeWindow={() => {detailsVisible = false}} pgIds={detailsVisible} />
{/if}
