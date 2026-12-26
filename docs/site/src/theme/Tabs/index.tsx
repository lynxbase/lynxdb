import React, {cloneElement, type ReactElement, type ReactNode} from 'react';
import clsx from 'clsx';
import useBaseUrl from '@docusaurus/useBaseUrl';
import {ThemeClassNames} from '@docusaurus/theme-common';
import {
  sanitizeTabsChildren,
  useScrollPositionBlocker,
  useTabs,
} from '@docusaurus/theme-common/internal';
import useIsBrowser from '@docusaurus/useIsBrowser';
import type {Props} from '@theme/Tabs';

interface TabLogoConfig {
  readonly lightSrc: string;
  readonly darkSrc?: string;
  readonly mono?: boolean;
  readonly wide?: boolean;
}

const TAB_LOGOS: Record<string, TabLogoConfig> = {
  linux: {lightSrc: '/img/logos/linux-color.svg'},
  macos: {lightSrc: '/img/logos/macos-mono.svg', mono: true},
  darwin: {lightSrc: '/img/logos/macos-mono.svg', mono: true},
  apple: {lightSrc: '/img/logos/macos-mono.svg', mono: true},
  windows: {lightSrc: '/img/logos/windows-color.svg'},
  docker: {lightSrc: '/img/logos/docker-color.svg'},
  'docker-compose': {lightSrc: '/img/logos/docker-color.svg'},
  go: {lightSrc: '/img/logos/go-color.svg', wide: true},
  source: {lightSrc: '/img/logos/go-color.svg', wide: true},
  github: {lightSrc: '/img/logos/github-circle.svg', mono: true},
  aws: {
    lightSrc: '/img/logos/aws-color.svg',
    darkSrc: '/img/logos/aws-mono.svg',
    wide: true,
  },
  sqs: {
    lightSrc: '/img/logos/aws-color.svg',
    darkSrc: '/img/logos/aws-mono.svg',
    wide: true,
  },
  parquet: {lightSrc: '/img/logos/parquet-color.svg'},
  iceberg: {lightSrc: '/img/logos/iceberg-color.svg'},
};

function TabIcon({value}: {value: string}): ReactNode {
  const cfg = TAB_LOGOS[value.toLowerCase()];
  const lightUrl = useBaseUrl(cfg?.lightSrc ?? '');
  const darkUrl = useBaseUrl(cfg?.darkSrc ?? '');

  if (!cfg) {
    return null;
  }

  if (cfg.darkSrc) {
    return (
      <>
        <img
          src={lightUrl}
          alt=""
          aria-hidden="true"
          className={clsx('lynx-tab-icon', 'lynx-logo--light-only', {
            'lynx-tab-icon--wide': cfg.wide,
          })}
        />
        <img
          src={darkUrl}
          alt=""
          aria-hidden="true"
          className={clsx('lynx-tab-icon', 'lynx-logo--dark-only', 'lynx-logo--mono', {
            'lynx-tab-icon--wide': cfg.wide,
          })}
        />
      </>
    );
  }

  return (
    <img
      src={lightUrl}
      alt=""
      aria-hidden="true"
      className={clsx('lynx-tab-icon', {
        'lynx-logo--mono': cfg.mono,
        'lynx-tab-icon--wide': cfg.wide,
      })}
    />
  );
}

interface TabValueItem {
  readonly value: string;
  readonly label?: string;
  readonly attributes?: Record<string, unknown>;
}

function TabList({
  className,
  block,
  selectedValue,
  selectValue,
  tabValues,
}: {
  className?: string;
  block?: boolean;
  selectedValue: string;
  selectValue: (v: string) => void;
  tabValues: readonly TabValueItem[];
}): ReactNode {
  const tabRefs: (HTMLLIElement | null)[] = [];
  const {blockElementScrollPositionUntilNextRender} = useScrollPositionBlocker();

  const handleTabChange = (
    event: React.FocusEvent<HTMLLIElement> | React.MouseEvent<HTMLLIElement> | React.KeyboardEvent<HTMLLIElement>,
  ) => {
    const newTab = event.currentTarget;
    const newTabIndex = tabRefs.indexOf(newTab);
    const newTabValue = tabValues[newTabIndex]?.value;
    if (newTabValue && newTabValue !== selectedValue) {
      blockElementScrollPositionUntilNextRender(newTab);
      selectValue(newTabValue);
    }
  };

  const handleKeydown = (event: React.KeyboardEvent<HTMLLIElement>) => {
    let focusElement: HTMLLIElement | null = null;
    switch (event.key) {
      case 'Enter':
      case ' ': {
        event.preventDefault();
        handleTabChange(event);
        break;
      }
      case 'ArrowRight': {
        const nextTab = tabRefs.indexOf(event.currentTarget) + 1;
        focusElement = tabRefs[nextTab] ?? tabRefs[0] ?? null;
        break;
      }
      case 'ArrowLeft': {
        const prevTab = tabRefs.indexOf(event.currentTarget) - 1;
        focusElement = tabRefs[prevTab] ?? tabRefs[tabRefs.length - 1] ?? null;
        break;
      }
      default:
        break;
    }
    focusElement?.focus();
  };

  return (
    <ul
      role="tablist"
      aria-orientation="horizontal"
      className={clsx('tabs', {'tabs--block': block}, className)}>
      {tabValues.map(({value, label, attributes}) => (
        <li
          role="tab"
          tabIndex={selectedValue === value ? 0 : -1}
          aria-selected={selectedValue === value}
          key={value}
          ref={(tabControl) => {
            tabRefs.push(tabControl);
          }}
          onKeyDown={handleKeydown}
          onClick={handleTabChange}
          {...(attributes as React.LiHTMLAttributes<HTMLLIElement>)}
          className={clsx('tabs__item', attributes?.className as string | undefined, {
            'tabs__item--active': selectedValue === value,
          })}>
          <TabIcon value={value} />
          <span>{label ?? value}</span>
        </li>
      ))}
    </ul>
  );
}

function TabContent({
  lazy,
  children,
  selectedValue,
}: {
  lazy?: boolean;
  children: ReactNode;
  selectedValue: string;
}): ReactNode {
  const childTabs = (Array.isArray(children) ? children : [children]).filter(
    Boolean,
  ) as ReactElement<{value: string; className?: string; hidden?: boolean}>[];

  if (lazy) {
    const selectedTabItem = childTabs.find(
      (tabItem) => tabItem.props.value === selectedValue,
    );
    if (!selectedTabItem) {
      return null;
    }
    return cloneElement(selectedTabItem, {
      className: clsx('lynx-tab-panel', selectedTabItem.props.className),
    });
  }

  return (
    <div className="lynx-tab-panel">
      {childTabs.map((tabItem, i) =>
        cloneElement(tabItem, {
          key: i,
          hidden: tabItem.props.value !== selectedValue,
        }),
      )}
    </div>
  );
}

function TabsComponent(props: Props): ReactNode {
  const tabs = useTabs(props);
  const isCodeTabs = props.groupId === 'query-lang';
  return (
    <div
      className={clsx(
        ThemeClassNames.tabs.container,
        'tabs-container',
        isCodeTabs ? 'lynx-code-tabs' : 'lynx-tabs',
      )}>
      <TabList {...tabs} className={props.className} block={props.block} />
      <TabContent lazy={props.lazy} selectedValue={tabs.selectedValue}>
        {props.children}
      </TabContent>
    </div>
  );
}

export default function Tabs(props: Props): ReactNode {
  const isBrowser = useIsBrowser();
  return (
    <TabsComponent key={String(isBrowser)} {...props}>
      {sanitizeTabsChildren(props.children)}
    </TabsComponent>
  );
}
