"""Which tools may each agent see and call?"""
from fnmatch import fnmatchcase
class Policy:
    def __init__(self,allow):self._allow=allow
    def is_allowed(self,agent,tool):return any(fnmatchcase(tool,p) for p in self._allow.get(agent,[]))
    def filter_tools(self,agent,tools):return [t for t in tools if self.is_allowed(agent,t["name"])]
