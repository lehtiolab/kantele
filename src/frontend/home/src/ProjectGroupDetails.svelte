<script>
import { onMount } from 'svelte';
import { getJSON, postJSON } from '../../datasets/src/funcJSON.js'
import { flashtime } from '../../util.js'
import DetailBox from './DetailBox.svelte'
import Owners from './Owners.svelte'
import DynamicSelect from '../../datasets/src/DynamicSelect.svelte'

export let closeWindow;
export let pgIds;

let notif = {errors: {}, messages: {}};
let pgroup;
let pgid = pgIds[0];
let newname = false;


// If user clicks pgroup, show that instead, run when projIds is updated:
$: {
  cleanFetchDetails(pgid);
}

async function updateProjectGroup() {
  const resp = await postJSON('/datasets/save/pgroup/', {
    newname: newname, pgroup_id: pgroup.id, head_id: pgroup.head_id});
  if (!resp.ok) {
    const msg = `Something went wrong trying to rename the project: ${resp.error}`;
    notif.errors[msg] = 1;
    setTimeout(function(msg) { notif.errors[msg] = 0 } , flashtime, msg);
  } else {
    const msg = 'Updated project group, renaming will have queued dataset move';
    notif.messages[msg] = 1;
    setTimeout(function(msg) { notif.messages[msg] = 0 } , flashtime, msg);
    // FIXME Should fix update in table as well
  }
}


async function changeMember(pgid, member, op) {
  const resp = await postJSON('datasets/save/pgmember/', {
    'pgroup_id': pgid, 
    'op': op,
    'member': member});
  if (!resp.ok) {
    const msg = `Something went wrong trying to change group member: ${resp.error}`;
    showError(msg);
  } else {
    fetchDetails(pgid);
  }
}


async function adminMember(pgid, member, op) {
  const resp = await postJSON('datasets/save/pgmember/', {
    pgroup_id: pgid, 
    op: 'admin',
    member: member});
  if (!resp.ok) {
    const msg = `Something went wrong trying to make group member admin: ${resp.error}`;
    showError(msg);
  } else {
    fetchDetails(pgid);
  }
}


async function fetchDetails(id) {
  let fetched = {}
  const resp = await getJSON(`/show/pgroup/${id}`);
  if (!resp.ok) {
    const msg = `Something went wrong fetching project group info: ${resp.error}`;
    notif.errors[msg] = 1;
    setTimeout(function(msg) { notif.errors[msg] = 0 } , flashtime, msg);
  } else {
    pgroup = Object.assign({}, resp);
    newname = resp.name;
  }
}

function cleanFetchDetails(pgid) {
  fetchDetails(pgid);
}

onMount(async() => {
  cleanFetchDetails(pgid);
});

</script>

<DetailBox notif={notif} closeWindow={closeWindow}>
  {#if pgroup}
  <p><span class="has-text-weight-bold">Registered: </span>{pgroup.regdate}</p>
  <p><span class="has-text-weight-bold"># datasets: </span>{pgroup.nrdsets}</p>
  <p><span class="has-text-weight-bold">Stored amount: </span>{pgroup.stored_total_xbytes}</p>
  <p><span class="has-text-weight-bold"># files: </span></p>
    {#each Object.entries(pgroup.nrstoredfiles) as fns}
      <p>
      {fns[1]} files of type <span class="has-text-weight-bold">{fns[0]}</span>
      </p>
  {/each}
  <hr>
  
  <h5 class="title is-5">Edit project group
      <button on:click={updateProjectGroup} class="button is-small is-danger">Update</button>
  </h5>
  <div class="field is-grouped">
    <p class="control is-expanded">
      <input class="input" bind:value={newname} type="text"> 
    </p>
  </div>

  <div class="field">
    <label class="label">Project group head</label>
    <div class="select">
      <select bind:value={pgroup.head_id}>
      {#each staff as {id, name}}
        <option value={id}>{name}</option>
      {/each}
      </select>
    </div>
  </div>

    <Owners
      title='Members'
      thing_id={pgid}
      users={pgroup.members}
      allowners={pgroup.allusers}
      changeOwner={changeMember}
      specialOwner={adminMember}
    />

  <p class="is-size-7">User members can create datasets, use storages/analysis connected to this project group</p>
  <p class="is-size-7">Admin members can make other users member of this group, edit this group, create projects</p>
  <hr />

  {/if}
 
</DetailBox>
