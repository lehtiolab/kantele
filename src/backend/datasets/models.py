from django.db import models
from django.db.models import Q
from django.contrib.auth.models import User
from rawstatus.models import RawFile, ServerShare, DataSecurityClass
from jobs.models import Job


class PrincipalInvestigator(models.Model):
    # Not for actual accounting (that would be external reference on the project table)
    # more for staff to know who to contact for an active project
    name = models.TextField(max_length=100)

    def __str__(self):
        return self.name


class ProjectGroup(models.Model):
    '''Project group which defines users allowed in that project.
    E.g. Local/research, corefac, consortiumABC, etc
    This will also limit where data of a given project can be stored, as well as
    which analysis profiles can be used
    '''
    name = models.TextField()
    active = models.BooleanField(default=True)
    registered = models.DateTimeField(auto_now_add=True)
    head = models.ForeignKey(User, on_delete=models.PROTECT)

    def validate_change(self, *, user):
        '''Check if user is allowed to change project group, and that name and head
        are correct
        '''
        samename = ProjectGroup.objects.filter(name=self.name)

        # existing pgroup, has an id:
        if self.pk:
            if not (UserPgroup.objects.filter(pgroup=self, user=user, admin=True).exists() or
                    self.head == user or user.is_superuser):
                return 'You are not authorized to change the project group', 

            # check if project group name not already exist
            elif samename.exclude(pk=self.pk):
                return f'Cannot change name to existing name {self.name}'

        # new pgroup
        else:
            if not (user.is_staff or user.is_superuser):
                return f'Must be staff user (PI) to create project groups'

            # check if project group name not already exist
            elif samename:
                return f'Cannot change name to existing name {self.name}'
        
        # head change or new pgroup:
        if not User.objects.filter(pk=self.head_id, is_staff=True, is_active=True):
            return 'Cannot make that user head of project group'

        elif not self.name:
            return 'Project group name cannot be empty'

        return False


class UserPgroup(models.Model):
    '''admin: can edit project group name, project shares,
    project analysisprofiles, close projects of group.
    Any member of Pgroup can create new projects in the group, and datasets
    for a project.
    Groups were all users need to start projects, like core facility,
    can make all the pgroup users admin
    '''
    pgroup = models.ForeignKey(ProjectGroup, on_delete=models.CASCADE)
    user = models.ForeignKey(User, on_delete=models.CASCADE)
    admin = models.BooleanField(default=False)
    # write: can edit datasets, create projects within this group, not edit them
    #write = models.BooleanField(default=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['pgroup', 'user'], name='uni_userpgroup')]

    @classmethod
    def dataset_backup_permission(cls, pgroup_id, user, dsid):
        pg_q = cls.objects.filter(pgroup_id=pgroup_id, user=user)
        if pg_q.filter(admin=True).exists():
            return True
        elif pg_q and DatasetOwner.objects.filter(dataset_id=dsid, user=user):
            return True
        elif user.is_superuser:
            return True
        else:
            return False

    @classmethod
    def dataset_save_permission(cls, pgroup_id, user, dsid):
        '''Admins and dset owners can change dataset and save, and add/delete owners
        '''
        pg_q = cls.objects.filter(pgroup_id=pgroup_id, user=user)
        if pg_q.filter(admin=True).exists():
            return True
        elif pg_q and DatasetOwner.objects.filter(dataset_id=dsid, user=user):
            return True
        elif user.is_superuser:
            return True
        else:
            return False

    @classmethod
    def dataset_storage_mzmlconvert_change(cls, pgroup_id, user):
        if user.is_superuser:
            return True
        return cls.objects.filter(pgroup_id=pgroup_id, user=user).exists()

    @classmethod
    def project_save_permission(cls, pgroup_id, user):
        '''Admins can create, edit, close, and merge projects'''
        if user.is_superuser:
            return True
        return cls.objects.filter(pgroup_id=pgroup_id, user=user, admin=True).exists()
    

class Project(models.Model):
    name = models.TextField(unique=True)
    pi = models.ForeignKey(PrincipalInvestigator, on_delete=models.CASCADE)
    active = models.BooleanField(default=True)
    registered = models.DateTimeField(auto_now_add=True)
    pgroup = models.ForeignKey(ProjectGroup, on_delete=models.CASCADE)
    # external ref for things like iLab API or something, can be blank
    externalref = models.TextField()


class ProjLogLevels(models.IntegerChoices):
    OPEN = 1, 'Opened'
    CLOSE = 2, 'Closed'
    INFO = 3, 'Info'
    # Security logs are for "user allowed to do X", "user X accessed sensitive data"
    SECURITY = 4, 'Security'
    # Critical will reach admin
    CRITICAL = 5, 'Critical'


class ProjectLog(models.Model):
    project = models.ForeignKey(Project, on_delete=models.CASCADE)
    date = models.DateTimeField(auto_now_add=True)
    level = models.IntegerField(choices=ProjLogLevels.choices)
    message = models.TextField()


class ProjectExpiry(models.Model):
    '''When project is set to expire, it will behave as a closed project, i.e.
    active=False
    - it is not possible to make new datasets,
    - it is not possible to add files to existing datasets
    But, its data will be available until the expiry date is finished
    - Raws are still on disk
    - You can still run an analysis on the datasets
    A record in this table is treated as a job, not a log, so changes to expiry, or
    expiry/reopen/new expire will not be tracked
    '''
    project = models.OneToOneField(Project, on_delete=models.CASCADE)
    date = models.DateTimeField()
    # active is basically now() < date, but its fast and easy to do a boolean lookup
    # and also need to know if an expired project has been cleaned up
    # active is updated in a cron job that runs delete_expired_files
    # so if that is not running, it will never update
    active = models.BooleanField(default=True)


class UserPtype(models.Model):
    # FIXME deprecate, we dont use this? is_staff now  is used for CF users
    # probably not a good idea anyway
    ptype = models.ForeignKey(ProjectTypeName, on_delete=models.CASCADE)
    user = models.ForeignKey(User, on_delete=models.CASCADE)


class Experiment(models.Model):
    name = models.TextField()
    project = models.ForeignKey(Project, on_delete=models.CASCADE)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['name', 'project'], name='uni_expproj')]


class RunName(models.Model):
    name = models.TextField(max_length=100)
    experiment = models.ForeignKey(Experiment, on_delete=models.CASCADE)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['name', 'experiment'], name='uni_runexp')]


class Species(models.Model):
    linnean = models.TextField(unique=True)
    popname = models.TextField()


class Datatype(models.Model):
    name = models.TextField(max_length=100)
    public = models.BooleanField(default=True)

    def __str__(self):
        return self.name

    @classmethod
    def get_quantprot_id(cls):
        return cls.objects.values('pk').get(name__icontains='quantitative')['pk']



class DatasetUIComponent(models.IntegerChoices):
    FILES = 1, 'Files'
    SAMPLES = 2, 'Samples'
    ACQUISITION = 3, 'MS Acquisition'
    DEFINITION = 4, 'Definition'
    SAMPLEPREP = 5, 'MS Sampleprep'
    LCSAMPLES = 6, 'LC samples'
    POOLEDLCSAMPLES = 7, 'Pooled LC samples'


class DatatypeComponent(models.Model):
    datatype = models.ForeignKey(Datatype, on_delete=models.CASCADE)
    component = models.IntegerField(choices=DatasetUIComponent.choices)

    def __str__(self):
        return f'{self.datatype.name} has component {DatasetUIComponent(self.component).label}'


class Dataset(models.Model):
    date = models.DateTimeField('date created')
    runname = models.OneToOneField(RunName, on_delete=models.CASCADE)
    #experiment = models.ForeignKey(Experiment, on_delete=models.CASCADE)
    #runname = models.TextField()
    datatype = models.ForeignKey(Datatype, on_delete=models.CASCADE)
    securityclass = models.IntegerField(choices=DataSecurityClass.choices)
    deleted = models.BooleanField(default=False) # for UI only, indicate deleted from active storage
    # deprecate purged
    purged = models.BooleanField(default=False) # for UI only, indicate permanent deleted from cold storage too
    locked = models.BooleanField(default=False)

    @staticmethod
    def query_creator(searchterms):
        query = Q()
        for term in searchterms:
            subquery = Q(runname__name__icontains=term)
            subquery |= Q(runname__experiment__name__icontains=term)
            subquery |= Q(runname__experiment__project__name__icontains=term)
            subquery |= Q(datatype__name__icontains=term)
            try:
                float(term)
            except ValueError:
                pass
            else:
                subquery |= Q(prefractionationdataset__hiriefdataset__hirief__start=term)
                subquery |= Q(prefractionationdataset__hiriefdataset__hirief__end=term)
            try:
                int(term)
            except ValueError:
                pass
            else:
                subquery |= Q(pk=term)
            query &= subquery
        return query


class DatasetServer(models.Model):
    '''
    - for 1. reporting of dataset locations to user in UI
          2. source of dset location for jobs
    - 1. will contain future locations (edit in views updates here immediately)
    - this is to make sure dataset paths of files wont be duplicates when running a job,
        but user will find out immediately here
    - cannot delete these rows or job runner will crash as dset jobs will have dss_id in kwargs
        but can be set to active=False, which is also future
    '''
    # FIXME check that jobs dont use this info from DB
    # Dataset and storageshare should NEVER change (in case of change it will be deactivation)
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    storageshare = models.ForeignKey(ServerShare, on_delete=models.CASCADE)
    # Storage loc can be renamed, the base one is used in jobs at processing stage, the _ui one is
    # updated by the UI immediately and jobs use it in the creation steps
    storage_loc = models.TextField()
    storage_loc_ui = models.TextField()
    # Keep track of when dataset was on storage (startdate when instantiated, last_date_used
    # and when files added/removed, used in analysis), for log or expiry reasons
    startdate = models.DateTimeField()
    last_date_used = models.DateTimeField(auto_now=True)
    # Active is an intention field, so when set to False, dataset will be deleted soon
    # So views can use it in order to know if their next job will work there.
    active = models.BooleanField(default=True)
    log = models.JSONField(default=list)

    class Meta:
        '''We will only have one server/storage loc combination (so no path crash),
        and each dataset can only be in a given server once'''
        constraints = [
                models.UniqueConstraint(fields=['storageshare', 'storage_loc'], name='uni_dsloc'),
                models.UniqueConstraint(fields=['storageshare', 'storage_loc_ui'], name='uni_dsloc_ui'),
                models.UniqueConstraint(fields=['dataset', 'storageshare'], name='uni_dsshare'),
                ]


class DatasetOwner(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    user = models.ForeignKey(User, on_delete=models.CASCADE)


class DCStates(models.IntegerChoices):
    OK = 1, 'OK'
    NEW = 2, 'New' # 
    INCOMPLETE = 3, 'Incomplete'
    ERROR = 4, 'Error'


class DatasetComponentState(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    dtcomp = models.ForeignKey(DatatypeComponent, on_delete=models.CASCADE)
    state = models.IntegerField(choices=DCStates.choices)
    # timestamp (when is saved/updated)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['dataset', 'dtcomp'], name='uni_dscomp')]


class DatasetRawFile(models.Model):
    # FIXME Restrict to single filetype per dataset somehow
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    rawfile = models.OneToOneField(RawFile, on_delete=models.CASCADE)


class DatasetSpecies(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    species = models.ForeignKey(Species, on_delete=models.CASCADE)


class ParamType(models.Model):
    typename = models.TextField()

    def __str__(self):
        return self.typename


class Labcategories(models.IntegerChoices):
    # FIXME should these be folded into the Datatype categories?
    # Even if they are only two?
    ACQUISITION = 1, 'MS Acquisition'
    SAMPLEPREP = 2, 'MS Sample prep'


class SampleprepParameter(models.Model):
    title = models.TextField(unique=True)
    active = models.BooleanField(default=True)

    def __str__(self):
        return self.title


class SampleprepParameterOption(models.Model):
    param = models.ForeignKey(SampleprepParameter, on_delete=models.CASCADE)
    value = models.TextField()
    active = models.BooleanField(default=True)

    def __str__(self):
        return self.value

    class Meta:
        constraints = [models.UniqueConstraint(fields=['param_id', 'value'], name='uni_sprepopt')]


class SampleprepParameterValue(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    value = models.ForeignKey(SampleprepParameterOption, on_delete=models.CASCADE)


class FieldParameter(models.Model):
    # adminable
    title = models.TextField()
    placeholder = models.TextField()
    paramtype = models.ForeignKey(ParamType, on_delete=models.CASCADE)
    category = models.IntegerField(choices=Labcategories.choices)
    active = models.BooleanField(default=True)

    def __str__(self):
        return self.title


class FieldParameterValue(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    param = models.ForeignKey(FieldParameter, on_delete=models.CASCADE)
    value = models.TextField()


class CheckboxParameter(models.Model):
    # adminable
    title = models.TextField()
    category = models.IntegerField(choices=Labcategories.choices)
    active = models.BooleanField(default=True)

    def __str__(self):
        return self.title


class CheckboxParameterOption(models.Model):
    param = models.ForeignKey(CheckboxParameter, on_delete=models.CASCADE)
    value = models.TextField()

    def __str__(self):
        return self.value


class CheckboxParameterValue(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    value = models.ForeignKey(CheckboxParameterOption, on_delete=models.CASCADE)


class Enzyme(models.Model):
    name = models.TextField()

    def __str__(self):
        return self.name


class EnzymeDataset(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    enzyme = models.ForeignKey(Enzyme, on_delete=models.CASCADE)


class QuantType(models.Model):
    name = models.TextField(unique=True)
    shortname = models.TextField()

    def __str__(self):
        return self.name


class QuantChannel(models.Model):
    name = models.TextField()

    def __str__(self):
        return self.name


class QuantTypeChannel(models.Model):
    quanttype = models.ForeignKey(QuantType, on_delete=models.CASCADE)
    channel = models.ForeignKey(QuantChannel, on_delete=models.CASCADE)

    def __str__(self):
        return '{} - {}'.format(self.quanttype.name, self.channel.name)


class QuantDataset(models.Model):
    dataset = models.OneToOneField(Dataset, on_delete=models.CASCADE)
    quanttype = models.ForeignKey(QuantType, on_delete=models.CASCADE)


class SampleMaterialType(models.Model):
    '''Different kind of samples, e.g. tissue, cell culture, plasma'''
    name = models.TextField()


class ProjectSample(models.Model):
    sample = models.TextField()
    project = models.ForeignKey(Project, on_delete=models.CASCADE)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['sample', 'project'], name='uni_sampleproj')]


class SampleMaterial(models.Model):
    sample = models.ForeignKey(ProjectSample, on_delete=models.CASCADE)
    sampletype = models.ForeignKey(SampleMaterialType, on_delete=models.CASCADE)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['sample', 'sampletype'], name='uni_sampletype')]


class SampleSpecies(models.Model):
    sample = models.ForeignKey(ProjectSample, on_delete=models.CASCADE)
    species = models.ForeignKey(Species, on_delete=models.CASCADE)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['sample', 'species'], name='uni_samplespecies')]


class DatasetSample(models.Model):
    '''Reporting model for keeping track of samples in datasets'''
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    projsample = models.ForeignKey(ProjectSample, on_delete=models.CASCADE)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['projsample', 'dataset'], name='uni_samds')]


class QuantSampleFile(models.Model):
    rawfile = models.OneToOneField(DatasetRawFile, on_delete=models.CASCADE)
    projsample = models.ForeignKey(ProjectSample, on_delete=models.CASCADE)


class QuantChannelSample(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    channel = models.ForeignKey(QuantTypeChannel, on_delete=models.CASCADE)
    projsample = models.ForeignKey(ProjectSample, on_delete=models.CASCADE)


class QuantFileChannel(models.Model):
    '''In non-pooled labelchecks the mapping is single-channel files'''
    channel = models.ForeignKey(QuantTypeChannel, on_delete=models.CASCADE)
    dsrawfile = models.OneToOneField(DatasetRawFile, on_delete=models.CASCADE)
    

class HiriefRange(models.Model):
    # adminable
    start = models.DecimalField(max_digits=5, decimal_places=2)
    end = models.DecimalField(max_digits=5, decimal_places=2)

    def __str__(self):
        return '{} - {}'.format(self.start, self.end)

    def get_path(self):
        return '{}_{}'.format(self.start, self.end)


class ExternalDatasetContact(models.Model):
    dataset = models.OneToOneField(Dataset, on_delete=models.CASCADE)
    email = models.TextField()


class Operator(models.Model):
    user = models.OneToOneField(User, on_delete=models.CASCADE)

    def __str__(self):
        return '{} {}'.format(self.user.first_name, self.user.last_name)


class OperatorDataset(models.Model):
    dataset = models.OneToOneField(Dataset, on_delete=models.CASCADE)
    operator = models.ForeignKey(Operator, on_delete=models.CASCADE)


class AcquisistionMode(models.IntegerChoices):
    DDA = 1, 'DDA'
    DIA = 2, 'DIA'


class AcquisistionModeDataset(models.Model):
    dataset = models.OneToOneField(Dataset, on_delete=models.CASCADE)
    acqmode = models.IntegerField(choices=AcquisistionMode.choices)


class ReversePhaseDataset(models.Model):
    dataset = models.OneToOneField(Dataset, on_delete=models.CASCADE)
    length = models.TextField()


class Prefractionation(models.Model):
    name = models.TextField()

    def __str__(self):
        return self.name


class PrefractionationDataset(models.Model):
    dataset = models.OneToOneField(Dataset, on_delete=models.CASCADE)
    prefractionation = models.ForeignKey(Prefractionation, on_delete=models.CASCADE)


class HiriefDataset(models.Model):
    pfdataset = models.OneToOneField(PrefractionationDataset, on_delete=models.CASCADE)
    hirief = models.ForeignKey(HiriefRange, on_delete=models.CASCADE)


class PrefractionationLength(models.Model):
    pfdataset = models.OneToOneField(PrefractionationDataset, on_delete=models.CASCADE)
    length = models.TextField()


class PrefractionationFractionAmount(models.Model):
    pfdataset = models.OneToOneField(PrefractionationDataset, on_delete=models.CASCADE)
    fractions = models.IntegerField()


class DatasetJob(models.Model):
    dataset = models.ForeignKey(Dataset, on_delete=models.CASCADE)
    job = models.ForeignKey(Job, on_delete=models.CASCADE)
