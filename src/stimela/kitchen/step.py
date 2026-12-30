import copy
import logging
import os
import os.path
import shutil
import time
from collections import OrderedDict
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import scabha.exceptions
from omegaconf import DictConfig, ListConfig, OmegaConf
from omegaconf.errors import OmegaConfBaseException
from rich.markup import escape
from scabha.basetypes import UNSET, URI, Placeholder, SkippedOutput, get_filelikes
from scabha.exceptions import AbortError, SubstitutionError, SubstitutionErrorList
from scabha.substitutions import SubstitutionNS
from scabha.validate import Unresolved, evaluate_and_substitute_object, join_quote

import stimela
from stimela import log_exception, stimelogging, task_stats
from stimela.backends import StimelaBackendSchema, runner
from stimela.config import EmptyDictDefault, EmptyListDefault
from stimela.display.display import display
from stimela.exceptions import (
    AssignmentError,
    BackendError,
    ScabhaBaseException,
    StepValidationError,
    StimelaCabRuntimeError,
)
from stimela.stimelogging import log_rich_payload

from .cab import Cab, get_cab_schema

Conditional = Optional[str]


def resolve_dotted_reference(key, base, current, context):
    """helper function to look up a key like a.b.c in a nested dict-like structure"""
    path = key.split(".")
    if path[0]:
        section = base
    else:
        if not current:
            raise NameError(f"{context}: leading '.' not permitted here")
        section = current
        path = path[1:]
        if not path:
            raise NameError(f"{context}: '.' not permitted")
    varname = path[-1]
    for element in path[:-1]:
        if not element:
            raise NameError(f"{context}: '..' not permitted")
        if element in section:
            section = section[element]
        else:
            raise NameError(f"{context}: '{element}' in '{key}' is not a valid config section")
    return section, varname


def apply_backend_varieties(backend_opts: DictConfig):
    """Helper function: if backend_opts.variety is defined,
    look it up in opts.backend_varieties, and apply settings from there. Returns
    (potentially modified) backend_opts DictConfig.
    Raises a KeyError if the variety is not defined
    """
    variety = getattr(backend_opts, "variety", None)
    if variety is not None:
        variety_opts = stimela.CONFIG.opts.backend_varieties.get(variety)
        if variety_opts is None:
            raise KeyError(f"backend variety '{variety}' is not defined")
        backend_opts = OmegaConf.merge(backend_opts, variety_opts)
    return backend_opts


OUTPUTS_EXISTS = "exist"
OUTPUTS_FRESH = "fresh"

# Sentinel values for skip_if_outputs modes
_SKIP_MODES = {OUTPUTS_EXISTS, OUTPUTS_FRESH}


def _check_output_existence(params, outputs_schema):
    """Check which file-type outputs exist.

    Returns a dict mapping output parameter names to booleans indicating
    whether all file(s) for that output exist.
    """
    result = {}
    for name, schema in outputs_schema.items():
        if name not in params:
            continue
        if schema.is_file_type:
            value = params[name]
            if isinstance(value, str):
                result[name] = os.path.exists(value)
            else:
                result[name] = False
        elif schema.is_file_list_type:
            filenames = params[name]
            if not filenames:
                result[name] = not schema.must_exist
            else:
                result[name] = all(isinstance(f, str) and os.path.exists(f) for f in filenames)
    return result


def _check_output_freshness(params, inputs_schema, outputs_schema):
    """Check which file-type outputs are fresh relative to inputs.

    Returns a dict mapping output parameter names to booleans indicating
    whether the output is fresh (newer than all inputs).
    """
    # Find the most recent input modification time
    max_mtime = 0
    for name, value in params.items():
        schema = {**inputs_schema, **outputs_schema}.get(name)
        if schema is None or not schema.is_input or schema.skip_freshness_checks:
            continue
        if schema.is_file_type:
            values = [value]
        elif schema.is_file_list_type:
            values = value
        else:
            continue
        for filename in values:
            if isinstance(filename, str) and os.path.exists(filename):
                mtime = os.path.getmtime(filename)
                if mtime > max_mtime:
                    max_mtime = mtime

    result = {}
    for name, schema in outputs_schema.items():
        if name not in params:
            continue
        if schema.is_file_type:
            value = params[name]
            if isinstance(value, str) and os.path.exists(value):
                if max_mtime == 0 or schema.skip_freshness_checks:
                    result[name] = True
                else:
                    result[name] = os.path.getmtime(value) >= max_mtime
            else:
                result[name] = False
        elif schema.is_file_list_type:
            filenames = params[name]
            if not filenames:
                result[name] = not schema.must_exist
            else:
                all_fresh = True
                for f in filenames:
                    if isinstance(f, str) and os.path.exists(f):
                        if max_mtime and not schema.skip_freshness_checks:
                            if os.path.getmtime(f) < max_mtime:
                                all_fresh = False
                                break
                    elif schema.must_exist is not False:
                        all_fresh = False
                        break
                result[name] = all_fresh
    return result


def _remove_outputs_on_error(params, outputs_schema, log):
    """Remove output files/directories that have remove_on_error set in metadata.

    This is called when a step fails, to clean up partial outputs (e.g. zarr directories).
    Set ``metadata: {remove_on_error: true}`` on an output parameter to enable this.
    """
    for name, schema in outputs_schema.items():
        if name not in params:
            continue
        if not schema.metadata.get("remove_on_error"):
            continue
        if not (schema.is_file_type or schema.is_file_list_type):
            continue

        if schema.is_file_type:
            filenames = [params[name]]
        else:
            filenames = params[name]

        for path in filenames:
            if not isinstance(path, str) or not os.path.exists(path):
                continue
            try:
                if os.path.isdir(path) and not os.path.islink(path):
                    shutil.rmtree(path)
                    log.warning(f"removed partial output directory '{path}' (remove_on_error)")
                else:
                    os.unlink(path)
                    log.warning(f"removed partial output file '{path}' (remove_on_error)")
            except OSError as exc:
                log.error(f"failed to remove '{path}' on error: {exc}")


@dataclass
class Step:
    """Represents one processing step of a recipe"""

    cab: Optional[Any] = None  # if not None, this step is a cab and this is the cab name
    recipe: Optional[Any] = None  # if not None, this step is a nested recipe
    params: Dict[str, Any] = EmptyDictDefault()  # assigns parameter values
    info: Optional[str] = None  # comment or info string
    skip: Optional[str] = None  # if this evaluates to True, step is skipped.
    skip_if_outputs: Optional[str] = None  # skip if outputs "exist' or "fresh"
    tags: List[str] = EmptyListDefault()

    name: str = ""  # step's internal name
    fqname: str = ""  # fully-qualified name e.g. recipe_name.step_label

    assign: Dict[str, Any] = EmptyDictDefault()  # assigns recipe-level variables when step is executed

    assign_based_on: Dict[str, Any] = EmptyDictDefault()
    # assigns recipe-level variables when step is executed based on value of another variable

    # optional backend settings
    backend: Optional[Dict[str, Any]] = None

    preamble: Dict[str, Any] = EmptyDictDefault()  # Dict[str, List[str]] of expressions evaluated before running
    epilogue: Dict[str, Any] = EmptyDictDefault()  # Dict[str, List[str]] of expressions evaluated after running

    def __post_init__(self):
        self.fqname = self.fqname or self.name
        if not bool(self.cab) and not bool(self.recipe):
            raise StepValidationError(f"step '{self.name}': step must specify either a cab or a nested recipe")
        if bool(self.cab) == bool(self.recipe):
            raise StepValidationError(f"step '{self.name}': step can't specify both a cab and a nested recipe")
        self.cargo = self.config = None
        self.tags = set(self.tags)
        # check backend setting
        if self.backend:
            try:
                OmegaConf.merge(StimelaBackendSchema, self.backend)
            except OmegaConfBaseException as exc:
                raise StepValidationError(f"step '{self.name}': invalid backend setting", exc)
        # convert params into standard dict, else lousy stuff happens when we insert non-standard objects
        if isinstance(self.params, DictConfig):
            self.params = OmegaConf.to_container(self.params)
        # after (pre)validation, this contains parameter values
        self.validated_params = None
        # parameters protected from assignment (because they've been set on the command line, presumably)
        self._assignment_overrides = set()
        # skip_if_outputs can be "exist", "fresh", or a formula expression (prefixed with = or containing {})
        if self.skip_if_outputs and self.skip_if_outputs not in _SKIP_MODES:
            if self.skip_if_outputs.startswith("=") or "{" in self.skip_if_outputs:
                self._skip_if_outputs_expr = True
            else:
                raise StepValidationError(
                    f"step '{self.name}': invalid skip_if_outputs='{self.skip_if_outputs}'. "
                    f"Expected 'exist', 'fresh', or a formula expression (starting with '=' or containing '{{}}')"
                )
        else:
            self._skip_if_outputs_expr = False
        # the "skip" attribute is reevaluated at runtime since it may contain substitutions, but if it's set to a bool
        # constant, self._skip will be preset already
        # validate skip attribute
        if self.skip in {"True", "true", "1"}:
            self._skip = True
        elif self.skip in {"False", "false", "0", "", None}:
            self._skip = False
        else:
            # otherwise, self._skip stays at None, and will be re-evaluated at runtime
            self._skip = None
        # check that preamble/epilogue entries are valid (each must be a list of expressions)
        for section_name in ["preamble", "epilogue"]:
            section = getattr(self, section_name)
            for key, value in section.items():
                if not isinstance(value, (list, ListConfig)):
                    raise StepValidationError(f"step '{self.name}': {section_name}.{key} must be a list of expressions")

    def summary(self, params=None, recursive=True, ignore_missing=False, inputs=True, outputs=True):
        summary_params = OrderedDict()
        for name, value in (params or self.validated_params or self.params).items():
            schema = self.cargo.inputs_outputs[name]
            if (inputs and (schema.is_input or schema.is_named_output)) or (outputs and schema.is_output):
                summary_params[name] = value
        return self.cargo and self.cargo.summary(
            recursive=recursive, params=summary_params, ignore_missing=ignore_missing
        )

    @property
    def finalized(self):
        return self.cargo is not None

    @property
    def missing_params(self):
        return OrderedDict(
            [
                (name, schema)
                for name, schema in self.cargo.inputs_outputs.items()
                if schema.required and name not in self.validated_params
            ]
        )

    @property
    def invalid_params(self):
        return [name for name, value in self.validated_params.items() if isinstance(value, scabha.exceptions.Error)]

    @property
    def unresolved_params(self):
        return [
            name
            for name, value in self.validated_params.items()
            if isinstance(value, Unresolved) and not isinstance(value, Placeholder)
        ]

    @property
    def inputs(self):
        return self.cargo.inputs

    @property
    def outputs(self):
        return self.cargo.outputs

    @property
    def inputs_outputs(self):
        return self.cargo.inputs_outputs

    @property
    def log(self):
        """Logger object passed from cargo"""
        return self.cargo and self.cargo.log

    @property
    def logopts(self):
        """Logger options passed from cargo"""
        return self.cargo and self.cargo.logopts

    @property
    def nesting(self):
        """Logger object passed from cargo"""
        return self.cargo and self.cargo.nesting

    def update_parameter(self, name, value):
        self.params[name] = value

    def unset_parameter(self, name):
        if name in self.params:
            del self.params[name]

    def update_log_options(self, **options):
        from .recipe import Recipe

        for setting, value in options.items():
            try:
                self.logopts[setting] = value
            except Exception as exc:
                raise AssignmentError(f"invalid {self.fqname}.log.{setting} setting", exc)
        # propagate to children
        if isinstance(self.cargo, Recipe):
            self.cargo.update_log_options(**options)

    _instantiated_cabs = {}

    def finalize(self, config=None, log=None, fqname=None, backend=None, nesting=0):
        from .recipe import Recipe, RecipeSchema

        if not self.finalized:
            if fqname is not None:
                self.fqname = fqname
            self.config = config = config or stimela.CONFIG

            # if recipe, validate the recipe with our parameters
            if self.recipe:
                # first, if it is a string, look it up in library
                recipe_name = f"{self.fqname}:recipe"
                if type(self.recipe) is str:
                    recipe_name = f"nested recipe '{self.recipe}'"
                    # undotted name -- look in lib.recipes
                    if "." not in self.recipe:
                        if self.recipe not in self.config.lib.recipes:
                            raise StepValidationError(f"recipe '{self.recipe}' not found in lib.recipes")
                        self.recipe = self.config.lib.recipes[self.recipe]
                    # dotted name -- look in config
                    else:
                        section, var = resolve_dotted_reference(
                            self.recipe, config, current=None, context=f"step '{self.name}'"
                        )
                        if var not in section:
                            raise StepValidationError(f"recipe '{self.recipe}' not found")
                        self.recipe = section[var]
                    # self.recipe is now hopefully a DictConfig or a Recipe object, so fall through below to validate it
                # instantiate from omegaconf object, if needed
                if type(self.recipe) is DictConfig:
                    try:
                        self.recipe = Recipe(**OmegaConf.unsafe_merge(RecipeSchema.copy(), self.recipe))
                    except OmegaConfBaseException as exc:
                        raise StepValidationError(f"error in recipe '{recipe_name}", exc)
                elif not isinstance(self.recipe, Recipe):
                    raise StepValidationError(
                        f"recipe field must be a string or a nested recipe, got {type(self.recipe)}"
                    )
                self.cargo = self.recipe
            else:
                if type(self.cab) is str:
                    if self.cab in self._instantiated_cabs:
                        self.cargo = copy.copy(self._instantiated_cabs[self.cab])
                    else:
                        if self.cab not in self.config.cabs:
                            raise StepValidationError(f"unknown cab '{self.cab}'")
                        try:
                            self._instantiated_cabs[self.cab] = Cab(**config.cabs[self.cab])
                            self.cargo = copy.copy(self._instantiated_cabs[self.cab])
                        except Exception as exc:
                            raise StepValidationError(f"error in cab '{self.cab}'", exc)
                else:
                    if type(self.cab) is DictConfig:
                        cab_name = f"{self.fqname}:cab"
                        try:
                            self.cab = Cab(**OmegaConf.unsafe_merge(get_cab_schema().copy(), self.cab))
                        except OmegaConfBaseException as exc:
                            raise StepValidationError(f"error in cab '{cab_name}", exc)
                    elif not isinstance(self.cab, Cab):
                        raise StepValidationError(f"cab field must be a string or an inline cab, got {type(self.cab)}")
                    self.cargo = self.cab
            self.cargo.name = self.cargo.name or self.name

            # flatten parameters
            self.cargo.apply_dynamic_schemas(self.params)
            self.params = self.cargo.flatten_param_dict(OrderedDict(), self.params)

            # if logger is not provided, then init one
            if log is None:
                log = stimela.logger().getChild(self.fqname)
                log.propagate = False

            # finalize the cargo
            self.cargo.finalize(config, log=log, fqname=self.fqname, backend=backend, nesting=nesting)

            # build dictionary of defaults from cargo
            self.defaults = {
                name: schema.default
                for name, schema in self.cargo.inputs_outputs.items()
                if schema.default is not UNSET and not isinstance(schema.default, Unresolved)
            }
            self.defaults.update(**self.cargo.defaults)

            # set missing parameters from defaults
            for name, value in self.defaults.items():
                if name not in self.params:
                    self.params[name] = value

            # check for valid backend
            backend_opts = apply_backend_varieties(
                OmegaConf.merge(backend or {}, self.cargo.backend or {}, self.backend or {})
            )
            backend_opts = OmegaConf.to_object(OmegaConf.merge(StimelaBackendSchema, backend_opts))
            runner.validate_backend_settings(backend_opts, log, cab=self.cargo if isinstance(self.cargo, Cab) else None)

    def prevalidate(self, subst: SubstitutionNS, root=False, backend=None):
        self.finalize(backend=backend)
        # apply dynamic schemas
        params = self.params
        if self.cargo.has_dynamic_schemas:
            # prevalidate in order to resolve substitutions in existing parameters
            params = self.cargo.prevalidate(params, subst, root=root)
            self.cargo.apply_dynamic_schemas(params, subst)
            # will prevalidate again below based on these updated schemas
        # validate cab or recipe
        params = self.validated_params = self.cargo.prevalidate(params, subst, backend=backend, root=root)
        # add missing outputs
        for name, schema in self.cargo.outputs.items():
            if name not in params and schema.required and not schema.is_named_output:
                params[name] = UNSET(name)
        self.log.debug(
            f"{self.cargo.name}: {len(self.missing_params)} missing, "
            f"{len(self.invalid_params)} invalid and "
            f"{len(self.unresolved_params)} unresolved parameters"
        )
        if self.invalid_params:
            raise StepValidationError(
                f"step '{self.name}': {self.cargo.name} has the following invalid parameters: "
                f"{join_quote(self.invalid_params)}"
            )
        return params

    def log_summary(self, level, title, color=None, ignore_missing=True, inputs=False, outputs=False):
        extra = dict(color=color)
        if self.log.isEnabledFor(level):
            self.log.log(level, f"### {title}", extra=extra)
            for line in self.summary(recursive=False, inputs=inputs, outputs=outputs, ignore_missing=ignore_missing):
                self.log.log(level, escape(line), extra=extra)

    def log_exception(self, exc, severity="error", log=None):
        log_exception(exc, severity=severity, log=log or self.log)

    def assign_value(self, key: str, value: Any, override: bool = False):
        """assigns parameter value or nested variable value to this step

        Args:
            key (str): name
            value (Any): value
            override (bool): If True, value will override all future assignments (used for command-line overrides)
                             Defaults to False.
        """
        # ignore assignment if an override assignment was done earlier
        if key in self._assignment_overrides and not override:
            return
        if override:
            self._assignment_overrides.add(key)
        # assigning parameter directly? Add to self.params
        if key in self.inputs_outputs:
            self.params[key] = value
            # and remove from prevalidated params
            if self.validated_params and key in self.validated_params:
                del self.validated_params[key]
        # else delegate to cargo to assign
        else:
            try:
                self.cargo.assign_value(key, value, override=override)
            except ScabhaBaseException as exc:
                raise AssignmentError(f"{self.name}: invalid assignment {key}={value}", exc)

    def build(self, backend=None, rebuild=False, build_skips=False, log: Optional[logging.Logger] = None):
        # skipping step? ignore the build
        if self.skip is True and not build_skips:
            return
        backend = OmegaConf.merge(backend or {}, self.cargo.backend or {}, self.backend or {})
        log = log or self.log
        # recurse into sub-recipe
        from .recipe import Recipe

        if type(self.cargo) is Recipe:
            return self.cargo.build(backend, rebuild=rebuild, build_skips=build_skips, log=log)
        # else build
        else:
            # validate backend settings and call the build function
            try:
                backend_opts = OmegaConf.merge(self.config.opts.backend, backend)
                backend_opts = apply_backend_varieties(backend_opts)
                if getattr(backend_opts, "verbose", 0):
                    opts_yaml = OmegaConf.to_yaml(backend_opts)
                    log_rich_payload(self.log, "effective backend settings are", opts_yaml, syntax="yaml")
                backend_opts = OmegaConf.to_object(OmegaConf.merge(stimela.CONFIG.opts.backend, backend_opts))
                backend_runner = runner.validate_backend_settings(
                    backend_opts,
                    log,
                    cab=self.cargo if isinstance(self.cargo, Cab) else None,
                )
            except Exception as exc:
                newexc = BackendError("error validating backend settings", exc)
                raise newexc from None
            log.info(f"building image for step '{self.fqname}' using the {backend_runner.backend_name} backend")
            wrapper_or_backend = backend_opts.current_wrapper or backend_opts.current_backend
            display.set_display_style(wrapper_or_backend)
            with task_stats.declare_subtask(self.name, wrapper_or_backend):
                return backend_runner.build(self.cargo, log=log, rebuild=rebuild)

    def evaluate_section(self, which: str, subst) -> bool:
        """Evaluates preamble or epilogue expressions.

        Merges cargo and step sections by label (step overrides cargo).
        Each entry is a list of expressions evaluated with short-circuit AND semantics.
        Returns True if step should abort.
        """
        cargo_section = getattr(self.cargo, which, {})
        step_section = getattr(self, which, {})
        # merge: step labels override cargo labels
        merged = dict(cargo_section)
        merged.update(step_section)

        for label, expressions in merged.items():
            for expr_str in expressions:
                try:
                    result = evaluate_and_substitute_object(
                        expr_str,
                        subst,
                        recursion_level=-1,
                        location=[self.fqname, which, label],
                        log=self.log,
                        log_and_remember=stimelogging.log_and_remember,
                    )
                    # False or unset result skips remaining expressions in this label
                    if result is UNSET or isinstance(result, Unresolved) or not result:
                        self.log.critical(f"{which}: {label}: '{expr_str}' evaluates to {result}")
                        return True
                except AbortError as exc:
                    self.log.critical(str(exc))
                    return True
        return False

    def run(
        self,
        subst: SubstitutionNS,
        backend: Optional[DictConfig] = None,
        is_outer_step: bool = False,
        parent_log: Optional[logging.Logger] = None,
    ) -> Dict[str, Any]:
        """executes the step

        Args:
            backend (Dict, optional): Backend settings inherited from parent.
            subst (SubstitutionNS): Substitution namespace.
            parent_log (logging.Logger, optional): parent logger for parent-related messages. Defaults to using the
                step logger if not supplied.

        Raises:
            StimelaCabRuntimeError: RuntimeError
            RuntimeError: Runtime error
            StepValidationError: Step failed to validate

        Returns:
            Dict[str, Any]: step outputs
        """

        from .recipe import Recipe

        # some messages go to the parent logger -- if not defined, default to our own logger
        if parent_log is None:
            parent_log = self.log

        backend = OmegaConf.merge(backend or {}, self.cargo.backend or {}, self.backend or {})

        # validate backend settings
        try:
            backend_opts = OmegaConf.merge(self.config.opts.backend, backend)
            backend_opts = apply_backend_varieties(backend_opts)
            backend_opts = evaluate_and_substitute_object(
                backend_opts, subst, recursion_level=-1, location=[self.fqname, "backend"], log=self.log
            )
            if not is_outer_step and backend_opts.verbose:
                opts_yaml = OmegaConf.to_yaml(backend_opts)
                log_rich_payload(self.log, "current backend settings are", opts_yaml, syntax="yaml")
            backend_opts = OmegaConf.merge(StimelaBackendSchema, backend_opts)
            backend_opts = OmegaConf.to_object(backend_opts)
            backend_runner = runner.validate_backend_settings(
                backend_opts,
                self.log,
                cab=self.cargo if isinstance(self.cargo, Cab) else None,
            )
        except Exception as exc:
            newexc = BackendError("error validating backend settings", exc)
            raise newexc from None

        # if step is being explicitly skipped, omit from profiling, and drop info/warning messages to debug level
        explicit_skip = self.skip is True
        if explicit_skip:
            context = nullcontext()
            parent_log_info = parent_log_warning = parent_log.debug
        else:
            wrapper_or_backend = backend_opts.current_wrapper or backend_opts.current_backend
            context = task_stats.declare_subtask(self.name, wrapper_or_backend)
            stimelogging.declare_chapter(f"{self.fqname}")
            parent_log_info, parent_log_warning = parent_log.info, parent_log.warning

        if self.validated_params is None:
            self.prevalidate(subst)

        with context:
            # evaluate the skip attribute (it can be a formula and/or a {}-substititon)
            skip = self._skip
            if self._skip is None and subst is not None:
                skip = evaluate_and_substitute_object(self.skip, subst, location=[self.fqname, "skip"], log=self.log)
                if skip is UNSET:  # skip: =IFSET(recipe.foo) will return UNSET
                    skip = False
                self.log.debug(f"dynamic skip attribute evaluation returns {skip}")
                # formulas with unset variables return UNSET instance
                if isinstance(skip, UNSET):
                    if skip.errors:
                        raise StepValidationError(f"{self.fqname}.skip: error evaluating '{self.skip}'", skip.errors)
                    else:
                        raise StepValidationError(
                            f"{self.fqname}.skip: error evaluating '{self.skip}'",
                            SubstitutionError(f"unknown variable '{skip.value}'"),
                        )

            # Since prevalidation will have populated default values for potentially missing parameters, use those
            # values. For parameters that aren't missing, use whatever value that was suplied. {reserve order of
            # specified params, to allow ordered substitutions to occur
            params = self.params.copy()
            params.update([(key, value) for key, value in self.validated_params.items() if key not in params])

            skip_warned = False  # becomes True when warnings are given

            self.log.debug(f"validating inputs {subst and list(subst.keys())}")
            validated = None
            try:
                params = self.cargo.validate_inputs(
                    params, loosely=skip, remote_fs=backend_runner.is_remote_fs, subst=subst
                )
                validated = True

            except ScabhaBaseException as exc:
                severity = "warning" if skip else "error"
                level = logging.WARNING if skip else logging.ERROR
                if not exc.logged and not explicit_skip:
                    if type(exc) is SubstitutionErrorList:
                        self.log_exception(
                            StepValidationError("unresolved {}-substitution(s) in inputs:", exc.nested),
                            severity=severity,
                        )
                        # for err in exc.errors:
                        #     self.log.log(level, f"  {err}")
                    else:
                        self.log_exception(StepValidationError("error validating inputs:", exc), severity=severity)
                    exc.logged = True
                if not explicit_skip:
                    self.log_summary(level, "summary of inputs follows", color="WARNING", inputs=True)
                # raise up, unless step is being skipped
                if skip:
                    parent_log_warning("since the step is being skipped, this is not fatal")
                    skip_warned = True
                else:
                    raise

            self.validated_params.update(**params)

            # log inputs
            if validated and not skip:
                self.log_summary(logging.INFO, "validated inputs", color="GREEN", ignore_missing=True, inputs=True)
                if subst is not None:
                    subst._add_("current", params)
                    # add root if it hasn't been added yet
                    if "root" not in subst:
                        subst._add_("root", subst.current)

            ## check for (a) invalid params (b) unresolved inputs
            # (c) unresolved outputs of File/MS/Directory type
            invalid = self.invalid_params
            for name in self.unresolved_params:
                schema = self.cargo.inputs_outputs[name]
                if schema.is_input or schema.is_named_output:
                    invalid.append(name)
            if invalid:
                if skip:
                    parent_log_warning(f"invalid inputs: {join_quote(invalid)}")
                    if not skip_warned:
                        parent_log_warning("since the step was skipped, this is not fatal")
                        skip_warned = True
                else:
                    raise StepValidationError(
                        f"step '{self.name}': invalid inputs: {join_quote(invalid)}", log=self.log
                    )

            ## check if we need to skip based on existing/fresh file outputs
            skip_if_outputs = self.skip_if_outputs
            # don't check if skipping anyway
            if skip:
                skip_if_outputs = None
            # don't check if remote filesystem
            elif backend_runner.is_remote_fs:
                parent_log_info(f"ignoring skip_if_outputs: {skip_if_outputs} because backend has remote filesystem")
                skip_if_outputs = None
            # don't check if force-disabled (only for legacy "exist"/"fresh" modes)
            elif not self._skip_if_outputs_expr:
                if (skip_if_outputs == OUTPUTS_EXISTS and stimela.CONFIG.opts.disable_skips.exist) or (
                    skip_if_outputs == OUTPUTS_FRESH and stimela.CONFIG.opts.disable_skips.fresh
                ):
                    parent_log_info(f"ignoring skip_if_outputs: {skip_if_outputs} because it has been force-disabled")
                    skip_if_outputs = None

            ## Handle skip_if_outputs expression mode (issue #491)
            if skip_if_outputs and self._skip_if_outputs_expr:
                parent_log_info(f"evaluating skip_if_outputs expression: {skip_if_outputs}")
                # Build outputs_exist and outputs_fresh namespace dicts
                outputs_exist = _check_output_existence(params, self.outputs)
                outputs_fresh = _check_output_freshness(params, self.inputs, self.outputs)
                for name, val in outputs_exist.items():
                    parent_log_info(f"  outputs_exist.{name} = {val}")
                for name, val in outputs_fresh.items():
                    parent_log_info(f"  outputs_fresh.{name} = {val}")
                # Create a copy of subst with the extra namespaces
                skip_subst = subst.copy() if subst is not None else SubstitutionNS()
                skip_subst._add_("outputs_exist", outputs_exist, nosubst=True)
                skip_subst._add_("outputs_fresh", outputs_fresh, nosubst=True)
                # Evaluate the expression
                skip_result = evaluate_and_substitute_object(
                    skip_if_outputs, skip_subst, location=[self.fqname, "skip_if_outputs"], log=self.log
                )
                if skip_result is UNSET or isinstance(skip_result, Unresolved):
                    self.log.debug(f"skip_if_outputs expression returned unresolved: {skip_result}")
                elif skip_result:
                    parent_log_info("skip_if_outputs expression evaluated to True, skipping this step")
                    skip = True
                else:
                    parent_log_info("skip_if_outputs expression evaluated to False, proceeding")

            ## Legacy skip_if_outputs mode: "exist" or "fresh"
            elif skip_if_outputs:
                # max_mtime will remain 0 if we're not checking for freshness, or if there are no file-type inputs
                max_mtime, max_mtime_path = 0, None
                if skip_if_outputs == OUTPUTS_FRESH:
                    parent_log_info("checking if file-type outputs of step are fresh")
                    for name, value in params.items():
                        schema = self.inputs_outputs[name]
                        if schema.is_input and not schema.skip_freshness_checks:
                            if schema.is_file_type:
                                values = [value]
                            elif schema.is_file_list_type:
                                values = value
                            else:
                                continue
                            for filename in values:
                                if isinstance(filename, str) and os.path.exists(filename):
                                    mtime = os.path.getmtime(filename)
                                    if mtime > max_mtime:
                                        max_mtime = mtime
                                        max_mtime_path = filename
                    if max_mtime:
                        parent_log_info(f"  most recently modified input is {max_mtime_path} ({time.ctime(max_mtime)})")
                else:
                    parent_log_info("checking if file-type outputs of step exist")

                ## now go through outputs -- all_exist flag will be cleared if we find one that doesn't exist,
                ## or is older than an input
                all_exist = True
                for name, schema in self.outputs.items():
                    # ignore outputs not in params (implicit outputs will be already in there thanks to validation
                    # above)
                    if name in params:
                        # check for files or lists of files, and skip otherwise
                        if schema.is_file_type:
                            filenames = [params[name]]
                        elif schema.is_file_list_type:
                            filenames = params[name]
                            # empty list of files treated as non-existing output
                            if not filenames:
                                if schema.must_exist:
                                    all_exist = False
                                    parent_log_info(f"  {name}: no existing file(s)")
                                    break  # abort the check
                                else:
                                    parent_log_info(f"  {name}: no existing file(s), but they are not required")
                                    continue
                        else:
                            continue  # go on to next parameter
                        # collect messages rather than logging them directly, to avoid log diarrhea for long file
                        # lists
                        messages = []
                        # ok, we have a list of files to check
                        for num, value in enumerate(filenames):
                            # URI/File/Directory/MS are str subclasses; accept them.
                            if not isinstance(value, str):  # skip funny values that aren't strings
                                continue
                            # form up label for messages
                            label = f"{name}[{num}]" if schema.is_file_list_type else name
                            if os.path.exists(value):
                                # max_mtime==0 means we're only checking for existence, not freshness
                                if max_mtime:
                                    if schema.skip_freshness_checks:
                                        messages.append(f"{label} = {value} marked as skipped from freshness checks")
                                    else:
                                        mtime = os.path.getmtime(value)
                                        if mtime < max_mtime:
                                            parent_log_info(f"{label} = {value} is not fresh")
                                            all_exist = False
                                            break
                                        else:
                                            messages.append(f"{label} = {value} is fresh")
                                else:
                                    messages.append(f"{label} = {value} exists")
                            elif schema.must_exist is not False:
                                all_exist = False
                                parent_log_info(f"  {label} = {value} doesn't exist")
                                break
                            else:
                                messages.append(f"{label} = {value} doesn't exist, but is not required to")
                        # abort the checks if we encountered a fail
                        if not all_exist:
                            break
                        # else log the collected messages
                        if len(messages) > 2:
                            messages = [messages[0], "  ...", messages[-1]]
                        for msg in messages:
                            parent_log_info(f"  {msg}")
                if all_exist:
                    parent_log_info("all required outputs are OK, skipping this step")
                    skip = True

            if not skip:
                if self.evaluate_section("preamble", subst):
                    raise StepValidationError("aborting due to above", log=self.log)

                # check for outputs that need removal
                if not backend_runner.is_remote_fs:
                    for name, schema in self.outputs.items():
                        if name in params and schema.path_policies.remove_if_exists and schema.is_file_type:
                            path = params[name]
                            if isinstance(path, str) and os.path.exists(path):
                                if os.path.isdir(path) and not os.path.islink(path):
                                    shutil.rmtree(path)
                                else:
                                    os.unlink(path)

                # check for file-like inputs/outputs that don't have appropriate filesystem permissions
                if not backend_runner.is_remote_fs:

                    def _check_writable(fspath):
                        """Returns True if fspath is writable. For directories, requires
                        both W_OK and X_OK (search permission needed to create/modify entries)."""
                        mode = os.W_OK | os.X_OK if os.path.isdir(fspath) else os.W_OK
                        return os.access(fspath, mode)

                    for name, schema in self.cargo.inputs.items():
                        if name in params and schema.writable and schema.path_policies.check_permissions:
                            paths = get_filelikes(schema._dtype, params[name])
                            for path in paths:
                                uri = URI(path)
                                if uri.remote:
                                    continue
                                fspath = uri.path
                                if os.path.exists(fspath) and not _check_writable(fspath):
                                    raise StepValidationError(
                                        f"step '{self.name}': input '{name}' is not writable at '{fspath}'",
                                        log=self.log,
                                    )
                    for name, schema in self.cargo.outputs.items():
                        if (
                            name in params
                            and (schema.is_file_type or schema.is_file_list_type)
                            and schema.path_policies.check_permissions
                        ):
                            paths = get_filelikes(schema._dtype, params[name])
                            for path in paths:
                                uri = URI(path)
                                if uri.remote:
                                    continue
                                fspath = uri.path
                                if os.path.exists(fspath):
                                    if not _check_writable(fspath):
                                        raise StepValidationError(
                                            f"step '{self.name}': output '{name}' is not writable at '{fspath}'",
                                            log=self.log,
                                        )
                                else:
                                    realparent = os.path.dirname(os.path.abspath(os.path.realpath(fspath)))
                                    # only check if parent exists (new subdirs are handled by mkdir_parent policy)
                                    if realparent and os.path.exists(realparent) and not _check_writable(realparent):
                                        raise StepValidationError(
                                            f"step '{self.name}': output '{name}' parent directory is not "
                                            f"writable: '{realparent}'",
                                            log=self.log,
                                        )

                try:
                    if type(self.cargo) is Recipe:
                        self.cargo._run(params, subst, backend=backend)
                    elif type(self.cargo) is Cab:
                        display.set_display_style(backend_opts.current_wrapper or backend_opts.current_backend)
                        cabstat = backend_runner.run(
                            self.cargo, params=params, log=self.log, subst=subst, fqname=self.fqname
                        )
                        # check for runstate
                        if cabstat.success is False:
                            raise StimelaCabRuntimeError(f"error running cab '{self.cargo.name}'", cabstat.errors)
                        for msg in cabstat.warnings:
                            self.log.warning(f"cab '{self.cargo.name}': {msg}")
                        params.update(**cabstat.outputs)
                    else:
                        raise RuntimeError("step '{self.name}': unknown cargo type")
                except Exception:
                    # On error, remove outputs marked with remove_on_error (issue #290)
                    if not backend_runner.is_remote_fs:
                        _remove_outputs_on_error(params, self.outputs, self.log)
                    raise
            else:
                if self._skip is None and subst is not None:
                    parent_log_info("skipping step based on conditonal settings")
                else:
                    parent_log.debug("skipping step based on explicit setting")

            self.log.debug("validating outputs")
            validated = False

            try:
                params = self.cargo.validate_outputs(
                    params, loosely=skip, remote_fs=backend_runner.is_remote_fs, subst=subst
                )
                validated = True
            except ScabhaBaseException as exc:
                severity = "warning" if skip else "error"
                level = logging.WARNING if self.skip else logging.ERROR
                if not exc.logged:
                    if type(exc) is SubstitutionErrorList:
                        self.log_exception(
                            StepValidationError("unresolved {}-substitution(s) in outputs:", exc.nested),
                            severity=severity,
                        )
                        # for err in exc.errors:
                        #     self.log.log(level, f"  {err}")
                    else:
                        self.log_exception(StepValidationError("error validating outputs:", exc), severity=severity)
                    exc.logged = True
                # raise up, unless step is being skipped
                if skip:
                    self.log.warning("since the step was skipped, this is not fatal")
                else:
                    self.log_summary(level, "failed outputs", color="WARNING", inputs=False, outputs=True)
                    raise

            if validated:
                self.validated_params.update(**params)
                if subst is not None:
                    subst.current._merge_(params)
                self.log_summary(logging.DEBUG, "validated outputs", ignore_missing=True, outputs=True)

            if self.evaluate_section("epilogue", subst):
                raise StepValidationError("aborting due to above", log=self.log)

            # bomb out if an output was invalid
            invalid = [
                name
                for name in self.invalid_params + self.unresolved_params
                if name in self.cargo.outputs and self.cargo.outputs[name].required is not False
            ]
            if invalid:
                if skip:
                    parent_log_warning(f"invalid outputs: {join_quote(invalid)}")
                    parent_log_warning(
                        "since the step was skipped, this is not treated as an error for now, but may cause errors "
                        "downstream"
                    )
                    for key in invalid:
                        params[key] = SkippedOutput(key)
                else:
                    # check if invalid steps are due to subrecipe with skipped steps, ignpre those
                    truly_invalid = [name for name in invalid if not isinstance(params.get(name), SkippedOutput)]
                    if truly_invalid:
                        raise StepValidationError(f"invalid outputs: {join_quote(truly_invalid)}", log=self.log)
                    parent_log_warning(f"invalid outputs: {join_quote(invalid)}")
                    parent_log_warning(
                        "since some sub-steps were skipped, this is not treated as an error for now, but may cause "
                        "errors downstream"
                    )

        return params
