import unittest
from backend.validation import canonical_resource, resources_overlap
from backend.errors import ApiError


class PortablePaths(unittest.TestCase):
    def test_windows_drive_preserves_stored_key(self):
        value=canonical_resource('file',r'D:\Work\Project\tests\..\Artifact.txt','write')
        self.assertEqual(value['key'],'file:d:/work/project/artifact.txt')

    def test_windows_alias_slashes_match(self):
        a=canonical_resource('file',r'C:\Work\One','exclusive')
        b=canonical_resource('file','c:/work/one/file.txt','read')
        self.assertTrue(resources_overlap(a,b))

    def test_unc_and_git(self):
        self.assertEqual(canonical_resource('file',r'\\SERVER\Share\Folder','read')['key'],'file://server/share/folder')
        self.assertEqual(canonical_resource('git',r'D:\Work\Repo#Main','write')['key'],'git:d:/work/repo#main')

    def test_relative_and_device_paths_still_denied(self):
        for value in (r'C:relative',r'\rooted-without-drive',r'\\?\C:\private'):
            with self.assertRaises(ApiError):canonical_resource('file',value,'write')
