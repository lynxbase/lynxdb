import type {ReactNode} from 'react';
import DocBreadcrumbsOriginal from '@theme-original/DocBreadcrumbs';
import CopyMarkdownButton from '../../components/CopyMarkdownButton';

export default function DocBreadcrumbs(): ReactNode {
  return (
    <div className="lynx-doc-topbar">
      <div className="lynx-doc-topbar__crumbs">
        <DocBreadcrumbsOriginal />
      </div>
      <CopyMarkdownButton />
    </div>
  );
}
