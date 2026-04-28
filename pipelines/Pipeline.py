from abc import ABC, abstractmethod

class Pipeline(ABC):
    """
    The base class from which all other pipelines will inherit from and implement
    """
    @abstractmethod
    def execute(self):
        pass