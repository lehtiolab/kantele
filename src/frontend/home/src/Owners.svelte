<script>
  let owner_to_add = false;
  export let title;
  export let thing_id;
  export let users;
  export let changeOwner;
  export let specialOwner;
  export let allowners;

function new_owners(allowners, oldowners) {
  const difference = Object.keys(allowners).concat(Object.keys(oldowners)).reduce(function(r, cur) {
    if (!r.delete(cur)) {
      r.add(cur);
    } return r}, new Set());
  return Array.from(difference);
}

</script>


<div>
  <div class="has-text-weight-bold">{title}</div>
  <div class="field is-grouped is-grouped-multiline">
    {#each Object.entries(users) as [usrid, owner]}
    <div class="control">
      <div class="tags has-addons">
        <span class="tag is-light">{owner.name}</span>
        <a class="tag is-info is-delete" on:click={e => changeOwner(thing_id, usrid, 'del')}></a>

        {#if owner.special}
        <a class="tag {owner.specialcolor}" on:click={e => specialOwner(thing_id, usrid)}>{owner.special}</a>
        {/if}

      </div>
    </div>
    {/each}
  </div>
  <div class="field">
    <div class="control">
      <div class="select">
        <select bind:value={owner_to_add} on:change={e => changeOwner(thing_id, owner_to_add, 'add')}>
          <option disabled value={false}>Add an owner</option>
          {#each new_owners(allowners, users) as newusrid}
          <option value={newusrid}>{allowners[newusrid]}</option>
          {/each}
        </select>
      </div>
    </div>
  </div>
</div>
