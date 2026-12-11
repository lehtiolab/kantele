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

let newproj_name;
let newproj_pgroup_id = local_pgroup_id;
let newproj_piname;
let newproj_newpiname = '';
let newproj_pi_id = '';
let newproj_extref = '';
let projects;
$: newProjIsExternal = Boolean(newproj_pgroup_id !== local_pgroup_id);


const tablefields = [
  {id: 'name', name: 'Name', type: 'str', multi: false},
  {id: 'projects', name: '', help: 'Projects', type: 'icon', icon: 'project-diagram', links: 'proj_ids', linkroute: '#/projects'},
  {id: 'start', name: 'Registered', type: 'str', multi: false},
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

async function getProjDetails(projid) {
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

async function purgeProject() {
  for (let projid of selectedProjs) {
    await treatItems('datasets/purge/project/', 'project', 'purging', projid, notif);
  }
  updateNotif();
  projects = projects;
}

function cancelNewProjectGroup() {
  creatingNewProjectGroup = false;
  newproj_name = '';
  newproj_pgroup_id = local_pgroup_id;
  newproj_piname = '';
  newproj_newpiname = '';
  newproj_pi_id = '';
  newproj_extref = '';
}

async function saveProjectGroup() {
  let postdata = {
    name: newproj_name,
    pi_id: newproj_pi_id,
    pgroup_id: newproj_pgroup_id,
    extref: newproj_extref,
  };
  if (newProjIsExternal && newproj_newpiname) {
    postdata.newpiname = newproj_newpiname;
  }
  const resp = await postJSON('datasets/save/project/', postdata);
  if (!resp.ok) {
    const msg = resp.error;
    notif.errors[msg] = 1;
    setTimeout(function(msg) { notif.errors[msg] = 0 } , flashtime, msg);
  } else {
    addItem(resp.project)
    cancelNewProject();
  }

}

async function mergeProjects() {
  const resp = await postJSON('datasets/merge/projects/', {
    projids: selectedProjs,
  });
  if (!resp.ok) {
    const msg = `Something went wrong trying to rename the file: ${resp.error}`;
    notif.errors[msg] = 1;
    setTimeout(function(msg) { notif.errors[msg] = 0 } , flashtime, msg);
  } else {
    projects[fnid].filename = newname;
    const msg = `Queued file for renaming to ${newname}`;
    notif.messages[msg] = 1;
    setTimeout(function(msg) { notif.messages[msg] = 0 } , flashtime, msg);
  }
}

</script>

<Tabs tabshow="Projects" notif={notif} />

<a class="button is-small" title="New project group" on:click={e => creatingNewProjectGroup = true}>New project group</a>

{#if creatingNewProjectGroup}
<div class="box">
  <h5 class="title is-5">New project group
  <button on:click={cancelNewProjectGroup} class="button is-small is-danger">Cancel</button>
  </h5>
  <div class="field">
  <input class="input" bind:value={newproj_name} type="text" placeholder="Project group name"> 
  </div>

  <button class="button is-success" on:click={saveProjectGroup}>Save</button>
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
  getdetails={getProjDetails}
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
